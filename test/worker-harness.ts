import { randomUUID } from 'node:crypto';
import { type Client, type Pool } from 'pg';
import { JsonLogger } from '../src/common/logger';
import { createPool } from '../src/database/database';
import { claimJob, type ClaimedJob } from '../src/worker/claim';
import { type ChunkHooks, type ChunkResult, type ChunkSettings, processNextChunk } from '../src/worker/chunk';
import { JobWorker, type WorkerSettings } from '../src/worker/job-worker';
import { type DomainFixture, type httpClient } from './api-harness';
import { testConfig } from './helpers';

/** A worker connection pool exactly as a replica gets it (role worker: 1 connection). */
export function workerPool(databaseUrl: string, instanceId: string): Pool {
  return createPool(
    testConfig('worker', { DATABASE_URL: databaseUrl, INSTANCE_ID: instanceId }),
    new JsonLogger('worker', instanceId, 'fatal'),
  );
}

/** Submits through the real API (M3), so jobs and items are materialized as in production. */
export async function submitJob(
  request: ReturnType<typeof httpClient>,
  workspace: number,
  body: { destination_stage_id: number; filters: Record<string, unknown> },
): Promise<{ jobId: number; total: number }> {
  const res = await request('POST', '/bulk-moves', {
    workspace,
    body,
    headers: { 'idempotency-key': `job-${randomUUID()}` },
  });
  if (res.status !== 202) throw new Error(`submission failed: ${res.status} ${JSON.stringify(res.body)}`);
  return { jobId: res.body.job_id, total: res.body.total_count };
}

/**
 * Marks every queued or running job failed, so a test controls exactly which jobs can be claimed.
 * (failed + finished_at + no lease satisfies the job CHECKs whatever the counters.)
 */
export async function parkActiveJobs(sql: Client): Promise<void> {
  await sql.query(
    `UPDATE bulk_jobs SET status = 'failed', finished_at = now(), lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL
      WHERE status IN ('queued', 'running')`,
  );
}

/** Claims, then runs chunks until the job completes or stops; returns every chunk result. */
export async function runToCompletion(
  pool: Pool,
  workerId: string,
  settings: ChunkSettings,
): Promise<{ claimed: ClaimedJob; results: ChunkResult[] }> {
  const claimed = await claimJob(pool, workerId, settings.leaseTtlMs);
  if (!claimed) throw new Error('nothing to claim');
  const results: ChunkResult[] = [];
  for (;;) {
    const result = await processNextChunk(pool, claimed, settings);
    results.push(result);
    if (result.kind === 'completed' || result.kind === 'lease_lost') return { claimed, results };
  }
}

/**
 * The invariant query of Section 13 (every column must be true), plus the explicit accounting
 * identity total = moved + skipped + failed + pending (I13), with pending counted from the items.
 */
export async function invariants(sql: Client, jobId: number): Promise<Record<string, boolean>> {
  const { rows } = await sql.query<Record<string, boolean>>(
    `SELECT j.total_count = count(i.*) AS items_match_total,
            j.moved_count   = count(*) FILTER (WHERE i.status = 'moved')   AS moved_ok,
            j.skipped_count = count(*) FILTER (WHERE i.status = 'skipped') AS skipped_ok,
            j.failed_count  = count(*) FILTER (WHERE i.status = 'failed')  AS failed_ok,
            j.status <> 'completed' OR count(*) FILTER (WHERE i.status = 'pending') = 0 AS completed_has_no_pending,
            (SELECT count(*) FROM stage_transitions t WHERE t.bulk_job_id = j.id) = j.moved_count
              AS one_transition_per_move,
            NOT EXISTS (SELECT 1 FROM stage_transitions t
                          JOIN bulk_job_items x ON x.job_id = t.bulk_job_id AND x.opportunity_id = t.opportunity_id
                         WHERE t.bulk_job_id = j.id
                           AND (x.status <> 'moved' OR t.from_stage_id <> x.from_stage_id)) AS history_matches_items,
            j.total_count = j.moved_count + j.skipped_count + j.failed_count
                            + count(*) FILTER (WHERE i.status = 'pending') AS total_accounted
       FROM bulk_jobs j JOIN bulk_job_items i ON i.job_id = j.id
      WHERE j.id = $1
      GROUP BY j.id`,
    [jobId],
  );
  if (!rows[0]) throw new Error(`job ${jobId} has no items`);
  return rows[0];
}

export const ALL_TRUE = {
  items_match_total: true,
  moved_ok: true,
  skipped_ok: true,
  failed_ok: true,
  completed_has_no_pending: true,
  one_transition_per_move: true,
  history_matches_items: true,
  total_accounted: true,
};

let nextSourcePosition = 10;

/**
 * A fresh source stage in workspace A holding `count` deals, and a submitted job moving them to
 * `destination` (a2 by default). Tests that each use their own source stage never see each
 * other's deals.
 */
export async function jobWithDeals(
  fx: DomainFixture,
  request: ReturnType<typeof httpClient>,
  count: number,
  destination: number = fx.stage.a2,
): Promise<{ jobId: number; source: number; deals: number[] }> {
  const { rows } = await fx.sql.query<{ id: string }>(
    "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'Source', $2) RETURNING id",
    [fx.ws.a, nextSourcePosition++],
  );
  const source = Number(rows[0]?.id);
  const inserted = await fx.sql.query<{ id: number }>(
    `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
     SELECT $1, $2, 1, 'deal ' || g, g FROM generate_series(1, $3) g RETURNING id::int AS id`,
    [fx.ws.a, source, count],
  );
  const { jobId, total } = await submitJob(request, fx.ws.a, {
    destination_stage_id: destination,
    filters: { stage_ids: [source] },
  });
  if (total !== count) throw new Error(`expected ${count} targets, got ${total}`);
  return { jobId, source, deals: inserted.rows.map((r) => r.id).sort((x, y) => x - y) };
}

/** A one-shot signal: `open()` releases everyone awaiting `opened`. */
export function gate(): { open: () => void; opened: Promise<void> } {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, opened };
}

/** One line the worker logged: its message and fields, and when (Date.now()) it was logged. */
export type LoggedLine = Record<string, unknown> & { level: 'info' | 'warn' | 'error'; msg: string; at: number };

/**
 * A worker logger that records every line instead of printing it. `onLine` runs synchronously as
 * each line is logged, i.e. at that exact point of the worker's control flow.
 */
export function recordingLogger(
  instanceId: string,
  onLine: (line: LoggedLine) => void = () => undefined,
): { logger: JsonLogger; lines: LoggedLine[] } {
  const logger = new JsonLogger('worker', instanceId, 'fatal');
  const lines: LoggedLine[] = [];
  const record = (line: LoggedLine): void => {
    lines.push(line);
    onLine(line);
  };
  jest.spyOn(logger, 'info').mockImplementation((msg, fields) => record({ ...fields, level: 'info', msg, at: Date.now() }));
  const structured = (level: 'warn' | 'error') => (entry: unknown) =>
    record({ msg: '', ...(entry as Record<string, unknown>), level, at: Date.now() });
  jest.spyOn(logger, 'warn').mockImplementation(structured('warn'));
  jest.spyOn(logger, 'error').mockImplementation(structured('error'));
  return { logger, lines };
}

/** The log lines that end a worker's hold on a job (Section 6). */
const END_OF_SLICE = new Set([
  'job completed',
  'job retry scheduled',
  'job failed: retries exhausted',
  'job failed: destination stage is invalid',
  'job yielded',
  'lease lost; stopped without writing',
  'lease lost; wrote nothing',
  'job state write failed; job left to lease expiry',
]);

/**
 * One slice: a fresh JobWorker (its own pool, like a newly started replica) claims the due job,
 * runs it until it lets go of it, and stops. stop() is requested from inside the logging call that
 * ends the slice, before the loop can claim again (a yielded job is due at once), and the poll
 * interval is long, so it never claims twice. Returns everything it logged.
 */
export async function runSlice(
  databaseUrl: string,
  workerId: string,
  settings: Partial<WorkerSettings> = {},
  hooks: ChunkHooks = {},
): Promise<LoggedLine[]> {
  const pool = workerPool(databaseUrl, workerId);
  let stopping: Promise<void> | undefined;
  const { logger, lines } = recordingLogger(workerId, (line) => {
    if (END_OF_SLICE.has(line.msg)) stopping ??= worker.stop();
  });
  const worker: JobWorker = new JobWorker(
    pool,
    { workerId, chunkSize: 500, leaseTtlMs: 30_000, ...settings, pollIntervalMs: 60_000 },
    logger,
    hooks,
  );
  try {
    worker.start();
    const deadline = Date.now() + 25_000;
    while (!lines.some((l) => END_OF_SLICE.has(l.msg))) {
      if (Date.now() > deadline) throw new Error(`slice did not end; logged ${JSON.stringify(lines)}`);
      await new Promise((r) => setTimeout(r, 10));
    }
    await stopping;
    return lines;
  } finally {
    await worker.stop();
    await pool.end();
  }
}

/** Fast-forwards a job's backoff: makes a queued job claimable now. Returns the delay it skipped. */
export async function makeDue(sql: Client, jobId: number): Promise<number> {
  const { rows } = await sql.query<{ skipped_ms: number }>(
    `WITH before AS (SELECT available_at FROM bulk_jobs WHERE id = $1 AND status = 'queued' FOR UPDATE)
     UPDATE bulk_jobs j SET available_at = now() FROM before
      WHERE j.id = $1
     RETURNING (extract(epoch FROM before.available_at - now()) * 1000)::int AS skipped_ms`,
    [jobId],
  );
  if (!rows[0]) throw new Error(`job ${jobId} is not queued`);
  return rows[0].skipped_ms;
}
