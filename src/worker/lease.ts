import { serializeError } from '../common/logger';
import { type Queryable } from '../database/database';
import { type Lease } from './chunk';

/**
 * Hands a job back after a failed chunk (the chunk itself already rolled back). Token-guarded
 * like every job-state write (I11): it changes the job only if this worker still owns it, and
 * returns false when it does not, so a stale worker can never requeue another worker's job.
 *
 * The job becomes claimable no earlier than its lease would have expired, exactly when it would
 * have been reclaimed had the worker died instead, and the failure counts as one attempt, as a
 * reclaim does. That keeps M4's recovery timing; classified backoff and MAX_ATTEMPTS are M6.
 */
export async function releaseAfterFailure(db: Queryable, lease: Lease, failure: unknown): Promise<boolean> {
  const { message, code } = serializeError(failure);
  const { rowCount } = await db.query(
    `UPDATE bulk_jobs
        SET status = 'queued',
            lease_token = NULL,
            lease_expires_at = NULL,
            available_at = GREATEST(now(), lease_expires_at),
            attempts = attempts + 1,
            last_error = $3::jsonb
      WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [lease.jobId, lease.leaseToken, JSON.stringify({ message, code: code ?? null })],
  );
  return rowCount === 1;
}
