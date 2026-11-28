import { randomUUID } from 'node:crypto';
import { type Client, type Pool } from 'pg';
import { JsonLogger } from '../src/common/logger';
import { createPool } from '../src/database/database';
import { claimJob, type ClaimedJob } from '../src/worker/claim';
import { type ChunkResult, type ChunkSettings, processNextChunk } from '../src/worker/chunk';
import { type httpClient } from './api-harness';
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
    `UPDATE bulk_jobs SET status = 'failed', finished_at = now(), lease_token = NULL, lease_expires_at = NULL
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
