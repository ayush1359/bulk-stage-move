import { type Client } from 'pg';
import { BENCH_DB, connect, urlFor } from './bench-db';

/**
 * The correctness proof run after every benchmark (Section 13 invariant query, Section 14 B8).
 * Every check is a query for rows that must not exist; any row is a violation. The checks read
 * only committed data and cover every job in the database unless `jobIds` narrows them.
 */
interface Check {
  name: string;
  /** Returns offending rows; $1 is the job-id filter (NULL = all jobs). */
  sql: string;
}

const CHECKS: Check[] = [
  {
    // Section 13: counters equal item outcomes, completed means nothing pending, one transition
    // per move, transitions match items; plus total = moved + skipped + failed + pending.
    name: 'job counters match item outcomes and transitions',
    sql: `SELECT j.id AS job_id, q.*
            FROM bulk_jobs j CROSS JOIN LATERAL (
              SELECT j.total_count = count(i.*) AS items_match_total,
                     j.moved_count   = count(*) FILTER (WHERE i.status = 'moved')   AS moved_ok,
                     j.skipped_count = count(*) FILTER (WHERE i.status = 'skipped') AS skipped_ok,
                     j.failed_count  = count(*) FILTER (WHERE i.status = 'failed')  AS failed_ok,
                     j.status <> 'completed' OR count(*) FILTER (WHERE i.status = 'pending') = 0 AS completed_has_no_pending,
                     (SELECT count(*) FROM stage_transitions t WHERE t.bulk_job_id = j.id) = j.moved_count AS one_transition_per_move,
                     j.total_count = j.moved_count + j.skipped_count + j.failed_count
                                     + count(*) FILTER (WHERE i.status = 'pending') AS total_accounted
                FROM bulk_job_items i WHERE i.job_id = j.id) q
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1))
             AND NOT (q.items_match_total AND q.moved_ok AND q.skipped_ok AND q.failed_ok
                      AND q.completed_has_no_pending AND q.one_transition_per_move AND q.total_accounted)`,
  },
  {
    name: 'every moved item has its bulk transition (from its snapshot stage to the destination)',
    sql: `SELECT i.job_id, i.seq, i.opportunity_id FROM bulk_job_items i JOIN bulk_jobs j ON j.id = i.job_id
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1)) AND i.status = 'moved'
             AND NOT EXISTS (SELECT 1 FROM stage_transitions t
                              WHERE t.bulk_job_id = j.id AND t.opportunity_id = i.opportunity_id
                                AND t.from_stage_id = i.from_stage_id AND t.to_stage_id = j.dest_stage_id)`,
  },
  {
    name: 'every bulk transition belongs to a moved item of its job',
    sql: `SELECT t.id, t.bulk_job_id, t.opportunity_id FROM stage_transitions t JOIN bulk_jobs j ON j.id = t.bulk_job_id
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1))
             AND NOT EXISTS (SELECT 1 FROM bulk_job_items i
                              WHERE i.job_id = j.id AND i.opportunity_id = t.opportunity_id AND i.status = 'moved'
                                AND i.from_stage_id = t.from_stage_id AND t.to_stage_id = j.dest_stage_id)`,
  },
  {
    name: 'no opportunity has two bulk transitions from one job',
    sql: `SELECT bulk_job_id, opportunity_id, count(*) AS n FROM stage_transitions
           WHERE bulk_job_id IS NOT NULL AND ($1::bigint[] IS NULL OR bulk_job_id = ANY($1))
           GROUP BY 1, 2 HAVING count(*) > 1`,
  },
  {
    // A moved deal is in the destination, unless a later transition (a manual move) took it elsewhere.
    name: 'item outcomes match the opportunities’ current state',
    sql: `SELECT i.job_id, i.seq, i.status, i.reason, o.stage_id FROM bulk_job_items i JOIN bulk_jobs j ON j.id = i.job_id
            LEFT JOIN opportunities o ON o.workspace_id = j.workspace_id AND o.id = i.opportunity_id
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1))
             AND CASE
                   WHEN i.status = 'moved' THEN o.id IS NULL OR (o.stage_id <> j.dest_stage_id AND NOT EXISTS (
                          SELECT 1 FROM stage_transitions m JOIN stage_transitions b
                                   ON b.bulk_job_id = j.id AND b.opportunity_id = i.opportunity_id
                           WHERE m.opportunity_id = i.opportunity_id AND m.id > b.id))
                   WHEN i.status = 'skipped' AND i.reason = 'not_found' THEN o.id IS NOT NULL
                   WHEN i.status = 'skipped' THEN o.id IS NULL
                   ELSE false END`,
  },
  {
    name: 'jobs, items, stages and transitions stay inside the job’s workspace',
    sql: `SELECT j.id AS job_id, 'item opportunity in another workspace' AS problem FROM bulk_jobs j
            JOIN bulk_job_items i ON i.job_id = j.id JOIN opportunities o ON o.id = i.opportunity_id
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1)) AND o.workspace_id <> j.workspace_id
          UNION ALL
          SELECT j.id, 'destination stage in another workspace' FROM bulk_jobs j JOIN stages s ON s.id = j.dest_stage_id
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1)) AND s.workspace_id <> j.workspace_id
          UNION ALL
          SELECT t.bulk_job_id, 'transition in another workspace' FROM stage_transitions t JOIN bulk_jobs j ON j.id = t.bulk_job_id
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1)) AND t.workspace_id <> j.workspace_id`,
  },
  {
    // Lease fields are set together, iff running; a finished job carries none.
    name: 'lease fields are consistent with the status',
    sql: `SELECT id AS job_id, status, lease_token, lease_owner, lease_expires_at FROM bulk_jobs
           WHERE ($1::bigint[] IS NULL OR id = ANY($1))
             AND ((status = 'running') <> (lease_token IS NOT NULL AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
                  OR (status <> 'running' AND (lease_token IS NOT NULL OR lease_owner IS NOT NULL OR lease_expires_at IS NOT NULL)))`,
  },
  {
    // A stale worker that kept writing after its job ended would leave effects dated later.
    name: 'nothing was written to a finished job after it finished',
    sql: `SELECT j.id AS job_id, j.finished_at,
                 (SELECT max(processed_at) FROM bulk_job_items WHERE job_id = j.id) AS last_item,
                 (SELECT max(created_at) FROM stage_transitions WHERE bulk_job_id = j.id) AS last_transition
            FROM bulk_jobs j
           WHERE ($1::bigint[] IS NULL OR j.id = ANY($1)) AND j.finished_at IS NOT NULL
             AND (EXISTS (SELECT 1 FROM bulk_job_items WHERE job_id = j.id AND processed_at > j.finished_at)
                  OR EXISTS (SELECT 1 FROM stage_transitions WHERE bulk_job_id = j.id AND created_at > j.finished_at))`,
  },
];

export interface Violation {
  check: string;
  rows: Record<string, unknown>[];
}

/** Runs every check; an empty result means every invariant holds. */
export async function checkInvariants(db: Client, jobIds: number[] | null = null): Promise<Violation[]> {
  const violations: Violation[] = [];
  for (const check of CHECKS) {
    const { rows } = await db.query<Record<string, unknown>>(`${check.sql} LIMIT 20`, [jobIds]);
    if (rows.length > 0) violations.push({ check: check.name, rows });
  }
  return violations;
}

export const CHECK_NAMES: readonly string[] = CHECKS.map((c) => c.name);

/** `make bench-verify`: exits 1 if any invariant is violated in the benchmark database. */
async function main(): Promise<void> {
  const url = process.env.INVARIANTS_URL ?? urlFor(BENCH_DB);
  const jobArg = process.argv.indexOf('--job');
  const jobIds = jobArg >= 0 ? [Number(process.argv[jobArg + 1])] : null;
  const db = await connect(url);
  try {
    const violations = await checkInvariants(db, jobIds);
    const { rows } = await db.query<{ jobs: number }>('SELECT count(*)::int AS jobs FROM bulk_jobs');
    console.log(JSON.stringify({ database: new URL(url).pathname.slice(1), jobs: rows[0]!.jobs, checks: CHECK_NAMES.length, violations }, null, 2));
    if (violations.length > 0) process.exitCode = 1;
  } finally {
    await db.end();
  }
}

if (require.main === module) {
  main().catch((err: unknown) => {
    console.error(err);
    process.exitCode = 1;
  });
}
