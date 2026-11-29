import { type Client } from 'pg';
import { type BulkFilters } from '../src/bulk-moves/bulk-moves.requests';
import { percentile } from './measure';
import { type LogLine } from './stack';

/**
 * Submitting and following jobs. Anything other than success throws: a benchmark never records
 * numbers for a job that was not accepted, failed, or did not finish.
 */

export interface Submitted {
  jobId: number;
  total: number;
  /** Client-side latency of POST /bulk-moves, from send to the 202. */
  ms: number;
}

export async function submit(
  apiUrl: string,
  workspaceId: number,
  body: { destination_stage_id: number; filters: BulkFilters },
  idempotencyKey: string,
): Promise<Submitted> {
  const started = performance.now();
  const res = await fetch(`${apiUrl}/bulk-moves`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-workspace-id': String(workspaceId), 'idempotency-key': idempotencyKey },
    body: JSON.stringify(body),
  });
  const ms = performance.now() - started;
  const text = await res.text();
  if (res.status !== 202) throw new Error(`submission ${idempotencyKey} failed: ${res.status} ${text}`);
  const json = JSON.parse(text) as { job_id: number; total_count: number };
  return { jobId: json.job_id, total: json.total_count, ms };
}

export interface JobRow {
  id: number;
  status: string;
  total_count: number;
  moved_count: number;
  skipped_count: number;
  failed_count: number;
  attempts: number;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  lease_owner: string | null;
}

export async function jobRow(db: Client, jobId: number): Promise<JobRow> {
  const { rows } = await db.query<JobRow & { id: string }>(
    `SELECT id, status, total_count, moved_count, skipped_count, failed_count, attempts, created_at, started_at,
            finished_at, lease_owner FROM bulk_jobs WHERE id = $1`,
    [jobId],
  );
  if (!rows[0]) throw new Error(`job ${jobId} does not exist`);
  return { ...rows[0], id: Number(rows[0].id) };
}

/** Polls until `check` returns a value; throws `what` after `timeoutMs`. */
export async function waitUntil<T>(check: () => Promise<T | undefined>, timeoutMs: number, what: string, everyMs = 20): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value !== undefined) return value;
    if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs} ms waiting for ${what}`);
    await new Promise((r) => setTimeout(r, everyMs));
  }
}

/** Waits for the job to complete. Throws if it fails, or if it is not done within `timeoutMs`. */
export async function waitForCompletion(db: Client, jobId: number, timeoutMs: number): Promise<JobRow> {
  return waitUntil(
    async () => {
      const job = await jobRow(db, jobId);
      if (job.status === 'failed') throw new Error(`job ${jobId} failed (moved ${job.moved_count} of ${job.total_count})`);
      return job.status === 'completed' ? job : undefined;
    },
    timeoutMs,
    `job ${jobId} to complete`,
    100,
  );
}

export interface ChunkStats {
  chunks: number;
  rows: number;
  ms: { p50: number | null; p95: number | null; max: number | null };
  firstCommitAt: string | null;
  lastCommitAt: string | null;
  /** Chunk failures by SQLSTATE, from 'job retry scheduled' lines (e.g. 55P03 lock timeouts). */
  retries: Record<string, number>;
  inProcessRetries: number;
  yields: Record<string, number>;
  claims: number;
}

/** Per-chunk statistics of one job from the workers' structured log lines. */
export function chunkStats(logs: LogLine[], jobId: number): ChunkStats {
  const mine = logs.filter((l) => l.jobId === jobId);
  const commits = mine.filter((l) => l.msg === 'chunk committed');
  const durations = commits.map((l) => Number(l.ms));
  const count = (msg: string, key: string): Record<string, number> => {
    const out: Record<string, number> = {};
    for (const l of mine.filter((x) => x.msg === msg)) out[String(l[key])] = (out[String(l[key])] ?? 0) + 1;
    return out;
  };
  const times = commits.map((l) => l.time).sort();
  return {
    chunks: commits.length,
    rows: commits.reduce((n, l) => n + Number(l.moved) + Number(l.skipped) + Number(l.failed ?? 0), 0),
    ms: { p50: percentile(durations, 50), p95: percentile(durations, 95), max: percentile(durations, 100) },
    firstCommitAt: times[0] ?? null,
    lastCommitAt: times.at(-1) ?? null,
    retries: { '55P03': 0, '57014': 0, ...count('job retry scheduled', 'code') },
    inProcessRetries: mine.filter((l) => l.msg === 'chunk rolled back; retrying it in process').length,
    yields: count('job yielded', 'reason'),
    claims: mine.filter((l) => l.msg === 'job claimed').length,
  };
}

export type RecoveryChecks = Record<string, boolean | null>;

/**
 * What B7/B8 require of the database after a worker was signalled mid-job (null = not applicable):
 * committed progress survived the signal, the next owner resumed from it, attempts are as
 * documented (a SIGKILL reclaim after lease expiry counts 1, a SIGTERM yield counts 0), a SIGTERM
 * owner yielded after its chunk, and the job completed with every item processed.
 */
export function recoveryChecks(
  signal: 'SIGKILL' | 'SIGTERM',
  states: { atSignal: JobRow; afterSessionEnded: JobRow; reclaimed: JobRow; final: JobRow; stopYields: number },
): RecoveryChecks {
  const { atSignal, afterSessionEnded, reclaimed, final } = states;
  return {
    committed_progress_kept: afterSessionEnded.moved_count >= atSignal.moved_count,
    resumed_from_committed_state: reclaimed.moved_count >= afterSessionEnded.moved_count,
    attempts_as_documented: final.attempts === (signal === 'SIGKILL' ? 1 : 0),
    sigterm_yielded_after_its_chunk: signal === 'SIGTERM' ? states.stopYields === 1 : null,
    completed_with_every_item_processed:
      final.status === 'completed' && final.moved_count + final.skipped_count + final.failed_count === final.total_count,
  };
}
