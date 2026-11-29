import { TIMEOUT_CODES } from './failures';

/**
 * The numbers of the retry policy (Section 6). Pure functions, so every boundary is unit-tested.
 *
 * Attempt accounting. `attempts` counts interruptions that cost a run: a reclaim after lease
 * expiry and a job-level retry each add 1. A first claim, an in-process transaction retry and a
 * yield add nothing. A job is exhausted once attempts > MAX_ATTEMPTS, whichever path gets it
 * there: a job-level retry that would make attempts 9 marks the job failed (recording 9) instead
 * of requeueing it, and a claim that returns attempts 9 (a reclaim after a crash) fails the job
 * before running a chunk. A job therefore runs at most MAX_ATTEMPTS + 1 times.
 */
export const MAX_ATTEMPTS = 8;

/** In-process retries of one chunk after a deadlock or serialization failure (after the first try). */
export const TRANSACTION_RETRIES = 2;

/** The smallest chunk a timeout can shrink a slice to; a configured size below it is kept as is. */
export const MIN_CHUNK_SIZE = 50;

const JOB_RETRY_BASE_MS = 1_000;
const JOB_RETRY_CAP_MS = 300_000;
const JOB_RETRY_FLOOR_MS = 250;

export type Random = () => number;

export function isExhausted(attempts: number): boolean {
  return attempts > MAX_ATTEMPTS;
}

/** Jitter before an in-process chunk retry: uniform in [20, 200] ms. */
export function transactionRetryDelayMs(random: Random = Math.random): number {
  return 20 + Math.floor(random() * 181);
}

/**
 * Delay before the job is claimable again after its `attempt`-th job-level retry (1-based):
 * full jitter, uniform(0, min(300s, 1s × 2^(attempt−1))), never below 250 ms.
 */
export function jobRetryDelayMs(attempt: number, random: Random = Math.random): number {
  const ceiling = Math.min(JOB_RETRY_CAP_MS, JOB_RETRY_BASE_MS * 2 ** (attempt - 1));
  return Math.max(JOB_RETRY_FLOOR_MS, Math.floor(random() * ceiling));
}

/** What a job-level retry records, read back at the next claim. */
export interface RecordedFailure {
  code?: unknown;
  chunk_size?: unknown;
}

/**
 * Chunk size for a new slice of a job. After a lock or statement timeout the next slice runs at
 * half the size that timed out, down to MIN_CHUNK_SIZE. The size is derived from last_error, which
 * the retry write persisted, so the reduction survives a worker restart and applies whichever
 * worker claims the job next. Repeated timeouts keep halving; any other recorded failure (or none)
 * means the configured size. A yield or a failed chunk keeps the reduced size; the first committed
 * chunk clears last_error (chunk step (f)), so the slice after it runs at the configured size again.
 */
export function sliceChunkSize(configured: number, lastError: RecordedFailure | null): number {
  if (!lastError || typeof lastError.code !== 'string' || !TIMEOUT_CODES.has(lastError.code)) return configured;
  const failedSize =
    typeof lastError.chunk_size === 'number' && Number.isInteger(lastError.chunk_size) && lastError.chunk_size > 0
      ? lastError.chunk_size
      : configured;
  const floor = Math.min(MIN_CHUNK_SIZE, configured);
  return Math.min(configured, Math.max(floor, Math.floor(failedSize / 2)));
}
