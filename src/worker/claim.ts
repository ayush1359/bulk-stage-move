import { type Queryable, isPgError, toSafeInt } from '../database/database';
import { type RecordedFailure } from './retry-policy';

/** A job this worker owns, as returned by a successful claim. */
export interface ClaimedJob {
  jobId: number;
  workspaceId: number;
  destStageId: number;
  /** Proof of ownership: every write to the job or its items must match it. */
  leaseToken: string;
  attempts: number;
  cursorSeq: number;
  /** The failure recorded by the last job-level retry, if any: it decides this slice's chunk size. */
  lastError: RecordedFailure | null;
}

const UNIQUE_VIOLATION = '23505';
/** The per-workspace cap: at most one running job per workspace (I15). */
const ONE_RUNNING_PER_WORKSPACE = 'bj_one_running_per_ws';

/**
 * Claims one job (Section 6): the oldest due queued job whose workspace has nothing running, or a
 * running job whose lease expired (crash recovery). FOR UPDATE SKIP LOCKED lets concurrent
 * claimers pass over each other's rows instead of waiting. Each claim gets a fresh random token.
 *
 * The NOT EXISTS is only an optimization. Two claimers can still pick different queued jobs of one
 * workspace at the same time; the unique partial index bj_one_running_per_ws then fails the slower
 * one with 23505, which is a lost race and returns null, never an error.
 *
 * A first claim does not count as an attempt; reclaiming an expired lease does.
 */
export async function claimJob(db: Queryable, workerId: string, leaseTtlMs: number): Promise<ClaimedJob | null> {
  try {
    const { rows } = await db.query<{
      id: string;
      workspace_id: string;
      dest_stage_id: string;
      lease_token: string;
      attempts: number;
      cursor_seq: number;
      last_error: unknown;
    }>(
      `WITH c AS (
         SELECT j.id FROM bulk_jobs j
          WHERE (j.status = 'queued' AND j.available_at <= now()
                 AND NOT EXISTS (SELECT 1 FROM bulk_jobs r
                                  WHERE r.workspace_id = j.workspace_id AND r.status = 'running'))
             OR (j.status = 'running' AND j.lease_expires_at < now())
          ORDER BY j.available_at, j.id
          LIMIT 1
          FOR UPDATE SKIP LOCKED
       )
       UPDATE bulk_jobs j
          SET status = 'running',
              lease_token = gen_random_uuid(),
              lease_expires_at = now() + $2 * interval '1 millisecond',
              lease_owner = $1,
              attempts = j.attempts + CASE WHEN j.status = 'running' THEN 1 ELSE 0 END,
              started_at = coalesce(j.started_at, now())
         FROM c
        WHERE j.id = c.id
       RETURNING j.id, j.workspace_id, j.dest_stage_id, j.lease_token, j.attempts, j.cursor_seq, j.last_error`,
      [workerId, leaseTtlMs],
    );
    const row = rows[0];
    if (!row) return null;
    return {
      jobId: toSafeInt(row.id),
      workspaceId: toSafeInt(row.workspace_id),
      destStageId: toSafeInt(row.dest_stage_id),
      leaseToken: row.lease_token,
      attempts: row.attempts,
      cursorSeq: row.cursor_seq,
      lastError: isRecord(row.last_error) ? row.last_error : null,
    };
  } catch (err) {
    const lostRace =
      isPgError(err, UNIQUE_VIOLATION) && (err as { constraint?: string }).constraint === ONE_RUNNING_PER_WORKSPACE;
    if (lostRace) return null;
    throw err;
  }
}

function isRecord(value: unknown): value is RecordedFailure {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
