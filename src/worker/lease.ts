import { type Queryable } from '../database/database';
import { type Lease } from './chunk';

/**
 * The writes that end a lease without completing the job (Section 6). Each one is guarded by the
 * lease token and `status = 'running'`, like every job-state write (I11): it changes the job only
 * if this worker still owns it, and returns false when it does not, so a stale worker can never
 * requeue, fail or yield a job that another worker now owns. Each runs after the chunk transaction
 * has rolled back or committed, never inside it.
 *
 * The lease token is the only proof needed: attempts, last_error and status change only through a
 * claim (which issues a new token) or one of these writes (which clears it), so a matching token
 * also means the job's attempts are still the ones this worker claimed it with.
 */

/** What last_error holds after a failure. chunk_size drives the next slice's size (retry-policy). */
export interface LastError {
  message: string;
  code: string | null;
  category: string;
  constraint?: string;
  /** The chunk size in effect when a chunk failed. */
  chunk_size?: number;
  /** For a job failed at claim: the error recorded before the attempt that exhausted it. */
  previous?: unknown;
}

/** Job-level retry: back to queued, claimable after `delayMs`, one more attempt counted. */
export async function requeueForRetry(db: Queryable, lease: Lease, error: LastError, delayMs: number): Promise<boolean> {
  const { rowCount } = await db.query(
    `UPDATE bulk_jobs
        SET status = 'queued',
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            attempts = attempts + 1,
            last_error = $3::jsonb,
            available_at = now() + $4 * interval '1 millisecond'
      WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [lease.jobId, lease.leaseToken, JSON.stringify(error), delayMs],
  );
  return rowCount === 1;
}

/**
 * Terminal failure: retries are exhausted or the job cannot succeed. Committed chunks stay
 * committed and unprocessed items stay pending; the counters already equal the committed outcomes.
 * `countAttempt` adds the attempt that just failed (exhaustion from a job-level retry); a claim that
 * found the job exhausted, or a job-fatal error, leaves attempts as they are.
 */
export async function failJob(
  db: Queryable,
  lease: Lease,
  error: LastError,
  options: { countAttempt: boolean },
): Promise<boolean> {
  const { rowCount } = await db.query(
    `UPDATE bulk_jobs
        SET status = 'failed',
            finished_at = now(),
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            attempts = attempts + $4,
            last_error = $3::jsonb
      WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [lease.jobId, lease.leaseToken, JSON.stringify(error), options.countAttempt ? 1 : 0],
  );
  return rowCount === 1;
}

/**
 * Yield (SIGTERM): claimable again at once by any worker, without waiting for the lease to expire.
 * An interruption is not an attempt, and last_error is left as it is.
 */
export async function yieldJob(db: Queryable, lease: Lease): Promise<boolean> {
  const { rowCount } = await db.query(
    `UPDATE bulk_jobs
        SET status = 'queued',
            available_at = now(),
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL
      WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [lease.jobId, lease.leaseToken],
  );
  return rowCount === 1;
}
