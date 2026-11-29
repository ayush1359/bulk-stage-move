/**
 * Job health (Section 9): derived at read time from committed columns, never stored, so it cannot
 * drift from the job's real state. Rules, in evaluation order (the first match wins):
 *
 *   1. completed / failed  the terminal status itself
 *   2. stalled             running and lease_expires_at < now(): the worker is presumed dead; the
 *                          next claim recovers the job automatically (TTL + one poll)
 *   3. stuck               not terminal and no progress for 5 min, measured from
 *                          coalesce(last_progress_at, created_at): needs a human. Exception: a
 *                          queued job blocked by a healthy (progressing) running job of its own
 *                          workspace is never stuck; it is waiting for its workspace's slot
 *   4. progressing         running with a live lease
 *   5. retrying            queued with last_error set: a job-level retry is pending
 *   6. waiting             queued otherwise; blocked_by_job_id names the running job, if any
 *
 * Two points are not spelled out in Section 9 and were resolved with the owner (M7):
 * - The blocker exception in rule 3. Read literally, a job queued behind a long healthy job of its
 *   own workspace became stuck after 5 min, although nothing is wrong. A job that waits for a
 *   global worker (no blocker) still becomes stuck, which is how "no workers running" shows.
 * - Rule 4 covers every running job with a live lease. Section 9 says "now() − last_progress_at
 *   < 60s", which matched nothing for a job just claimed (last_progress_at NULL, or left over from
 *   an earlier slice). A live lease means a worker renewed it within the TTL, so it is working;
 *   rule 3 still catches a running job that commits nothing for 5 min.
 *
 * last_error is cleared by every committed chunk (worker chunk step (f)), so rule 5 means exactly
 * "the last thing that happened was a failure": a job that progressed and then yielded is waiting.
 */

export type JobStatus = 'queued' | 'running' | 'completed' | 'failed';
export type Health = 'completed' | 'failed' | 'stalled' | 'stuck' | 'progressing' | 'retrying' | 'waiting';

/** No progress for this long, outside the terminal states, needs a human (Section 9). */
export const STUCK_AFTER_MS = 5 * 60_000;

export interface HealthInput {
  status: JobStatus;
  createdAt: Date;
  lastProgressAt: Date | null;
  leaseExpiresAt: Date | null;
  hasLastError: boolean;
}

/** The running job of the same workspace, for a queued job (at most one: bj_one_running_per_ws). */
export interface Blocker {
  createdAt: Date;
  lastProgressAt: Date | null;
  leaseExpiresAt: Date | null;
}

/** `now` must be the database clock (now() read with the row), never the API host's clock. */
export function deriveHealth(job: HealthInput, now: Date, blocker: Blocker | null = null): Health {
  if (job.status === 'completed' || job.status === 'failed') return job.status;
  if (job.status === 'running' && isExpired(job.leaseExpiresAt, now)) return 'stalled';
  if (noProgressFor(job, now) > STUCK_AFTER_MS && !(job.status === 'queued' && isHealthy(blocker, now))) {
    return 'stuck';
  }
  if (job.status === 'running') return 'progressing';
  return job.hasLastError ? 'retrying' : 'waiting';
}

/** A blocker is healthy when it would itself be reported as progressing. */
function isHealthy(blocker: Blocker | null, now: Date): boolean {
  if (!blocker) return false;
  const asJob: HealthInput = { status: 'running', hasLastError: false, ...blocker };
  return deriveHealth(asJob, now) === 'progressing';
}

function isExpired(leaseExpiresAt: Date | null, now: Date): boolean {
  return leaseExpiresAt !== null && leaseExpiresAt.getTime() < now.getTime();
}

function noProgressFor(job: { createdAt: Date; lastProgressAt: Date | null }, now: Date): number {
  return now.getTime() - (job.lastProgressAt ?? job.createdAt).getTime();
}
