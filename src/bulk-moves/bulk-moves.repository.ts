import { type Queryable, toSafeInt } from '../database/database';
import { type BulkFilters } from './bulk-moves.requests';

/** Parameterized SQL for the submission transaction. */

/** The 50,000-target cap, also a CHECK on total_count. Materialization reads one row past it to detect overflow without a count. */
export const MAX_TARGETS = 50_000;

export interface JobHandle {
  id: number;
  status: 'queued' | 'running' | 'completed' | 'failed';
  total_count: number;
  created_at: Date;
}

interface JobRow {
  id: string;
  status: JobHandle['status'];
  total_count: number;
  created_at: Date;
}

function toHandle(row: JobRow): JobHandle {
  return { id: toSafeInt(row.id), status: row.status, total_count: row.total_count, created_at: row.created_at };
}

/** Which of `stageIds` exist in the workspace. Scoped, so a foreign stage looks missing. */
export async function existingStageIds(
  db: Queryable,
  workspaceId: number,
  stageIds: number[],
): Promise<Set<number>> {
  const { rows } = await db.query<{ id: string }>(
    'SELECT id FROM stages WHERE workspace_id = $1 AND id = ANY($2::bigint[])',
    [workspaceId, stageIds],
  );
  return new Set(rows.map((r) => toSafeInt(r.id)));
}

/**
 * Step 1: the job row and the idempotency claim in one statement. Returns null when the key
 * already exists in this workspace (a concurrent holder is waited for on the unique index).
 */
export async function insertJob(
  db: Queryable,
  job: { workspaceId: number; key: string; hash: Buffer; filtersJson: string; destinationStageId: number },
): Promise<number | null> {
  const { rows } = await db.query<{ id: string }>(
    `INSERT INTO bulk_jobs (workspace_id, idempotency_key, request_hash, filters, dest_stage_id, total_count)
     VALUES ($1, $2, $3, $4::jsonb, $5, 0)
     ON CONFLICT (workspace_id, idempotency_key) DO NOTHING
     RETURNING id`,
    [job.workspaceId, job.key, job.hash, job.filtersJson, job.destinationStageId],
  );
  return rows[0] ? toSafeInt(rows[0].id) : null;
}

/**
 * Builds step 2: one INSERT ... SELECT whose READ COMMITTED snapshot is the job's target set.
 * Only the filters present are appended, each as its own parameterized predicate: no
 * "($x IS NULL OR col = $x)" catch-alls, so the planner sees exactly the query being run.
 */
export function materializationQuery(
  jobId: number,
  workspaceId: number,
  destinationStageId: number,
  filters: BulkFilters,
): { text: string; values: unknown[] } {
  const values: unknown[] = [jobId, workspaceId, destinationStageId];
  const where = ['o.workspace_id = $2', 'o.stage_id <> $3'];
  const param = (value: unknown, cast = ''): string => {
    values.push(value);
    return `$${values.length}${cast}`;
  };
  if (filters.stage_ids) where.push(`o.stage_id = ANY(${param(filters.stage_ids, '::bigint[]')})`);
  if (filters.owner_ids) where.push(`o.owner_id = ANY(${param(filters.owner_ids, '::bigint[]')})`);
  if (filters.statuses) where.push(`o.status = ANY(${param(filters.statuses, '::text[]')})`);
  if (filters.value_min_cents !== undefined) where.push(`o.value_cents >= ${param(filters.value_min_cents)}`);
  if (filters.value_max_cents !== undefined) where.push(`o.value_cents <= ${param(filters.value_max_cents)}`);
  if (filters.created_from) where.push(`o.created_at >= ${param(filters.created_from, '::timestamptz')}`);
  if (filters.created_to) where.push(`o.created_at < ${param(filters.created_to, '::timestamptz')}`);

  return {
    text: `INSERT INTO bulk_job_items (job_id, seq, opportunity_id, expected_version, from_stage_id)
SELECT $1, row_number() OVER (ORDER BY o.stage_id, o.id), o.id, o.version, o.stage_id
  FROM opportunities o
 WHERE ${where.join('\n   AND ')}
 ORDER BY o.stage_id, o.id
 LIMIT ${MAX_TARGETS + 1}`,
    values,
  };
}

/** Runs step 2 and returns how many items it inserted (at most MAX_TARGETS + 1). */
export async function materializeItems(
  db: Queryable,
  jobId: number,
  workspaceId: number,
  destinationStageId: number,
  filters: BulkFilters,
): Promise<number> {
  const { text, values } = materializationQuery(jobId, workspaceId, destinationStageId, filters);
  const { rowCount } = await db.query(text, values);
  return rowCount ?? 0;
}

/** Step 4: fix total_count; zero targets complete immediately. */
export async function finalizeJob(db: Queryable, jobId: number, total: number): Promise<JobHandle> {
  const { rows } = await db.query<JobRow>(
    `UPDATE bulk_jobs
        SET total_count = $2,
            status      = CASE WHEN $2 = 0 THEN 'completed' ELSE 'queued' END,
            finished_at = CASE WHEN $2 = 0 THEN now() END
      WHERE id = $1
      RETURNING id, status, total_count, created_at`,
    [jobId, total],
  );
  if (!rows[0]) throw new Error(`job ${jobId} vanished before finalization`);
  return toHandle(rows[0]);
}

/** The duplicate path's re-read: a separate statement, so it sees the winner's committed row. */
export async function findJobByKey(
  db: Queryable,
  workspaceId: number,
  key: string,
): Promise<(JobHandle & { request_hash: Buffer }) | null> {
  const { rows } = await db.query<JobRow & { request_hash: Buffer }>(
    `SELECT id, request_hash, status, total_count, created_at
       FROM bulk_jobs WHERE workspace_id = $1 AND idempotency_key = $2`,
    [workspaceId, key],
  );
  return rows[0] ? { ...toHandle(rows[0]), request_hash: rows[0].request_hash } : null;
}
