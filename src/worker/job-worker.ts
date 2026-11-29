import { type Pool } from 'pg';
import { type JsonLogger, serializeError } from '../common/logger';
import { claimJob, type ClaimedJob } from './claim';
import { type ChunkHooks, type ChunkMode, type ChunkResult, type ChunkSettings, processNextChunk } from './chunk';
import { classifyFailure, type Failure } from './failures';
import { failJob, type LastError, requeueForRetry, yieldJob } from './lease';
import {
  isExhausted,
  jobRetryDelayMs,
  MAX_ATTEMPTS,
  sliceChunkSize,
  TRANSACTION_RETRIES,
  transactionRetryDelayMs,
} from './retry-policy';

export interface WorkerSettings extends Omit<ChunkSettings, 'mode'> {
  workerId: string;
  pollIntervalMs: number;
  /**
   * Fairness. After this long holding a job, the worker yields it (queued at now())
   * at the next chunk boundary, so FIFO by available_at rotates jobs whenever they outnumber
   * workers. Production sets 20s; omitted (tests only), a slice is unbounded.
   */
  timeSliceMs?: number;
  /**
   * Pacing: after each committed chunk of n items, sleep max(0, n / rate − elapsed),
   * so one job processes at most this many items per second. Production sets 2,000; omitted
   * (tests only), chunks run back to back.
   */
  pacingRowsPerSec?: number;
}

/** A chunk that rolled back after stop() and was deliberately not run again: the job yields. */
type ChunkStep = ChunkResult | { kind: 'interrupted' };

type Context = Record<string, unknown>;

/**
 * One job loop per worker replica (the replica count is the global bulk concurrency): claim a job, run its chunks until it completes, fails
 * or the lease is lost, then poll again. Polling alone is sufficient; nothing is pushed to the worker.
 *
 * The loop holds no authoritative state. The job it works on is identified by a lease that every
 * chunk re-proves in the database, and all progress lives in committed rows. Recovery:
 *
 * - A deadlock or serialization failure re-runs the chunk in a new transaction, up to twice.
 * - A class 23 error from one row re-runs the chunk in row mode (one savepoint per item).
 * - Any other failure ends the slice: the job is requeued with backoff (one more attempt), or
 *   failed once attempts would exceed MAX_ATTEMPTS, or failed at once if its destination is invalid.
 * - stop() (SIGTERM) lets the chunk in flight finish, starts no other, and yields the job.
 *
 * Fairness: each committed chunk is paced to the row rate, and once the time slice
 * is used up the job yields at the next chunk boundary through the same token-guarded write.
 *
 * Every write that ends the lease is token-guarded; if the lease was lost it writes nothing. If such
 * a write itself fails (e.g. the database is down), the job stays running and lease expiry recovers it.
 */
export class JobWorker {
  private stopping = false;
  private loop: Promise<void> | undefined;
  private wakeUp: (() => void) | undefined;

  constructor(
    private readonly pool: Pool,
    private readonly settings: WorkerSettings,
    private readonly logger: JsonLogger,
    /** Test seams only; production passes none. */
    private readonly hooks: ChunkHooks = {},
  ) {}

  start(): void {
    this.loop ??= this.run();
  }

  /** Stops claiming and starting chunks; resolves once an in-flight chunk has finished and the job yielded. */
  async stop(): Promise<void> {
    if (!this.stopping) this.logger.info('stop requested', { workerId: this.settings.workerId }, 'Worker');
    this.stopping = true;
    this.wakeUp?.();
    await this.loop;
  }

  private async run(): Promise<void> {
    while (!this.stopping) {
      const job = await this.claimNextJob();
      if (job) {
        await this.processJob(job);
      } else if (!this.stopping) {
        // stop() may have run while the claim was in flight; its wake-up call then found no sleep.
        await this.sleep(this.settings.pollIntervalMs);
      }
    }
  }

  private async claimNextJob(): Promise<ClaimedJob | null> {
    try {
      return await claimJob(this.pool, this.settings.workerId, this.settings.leaseTtlMs);
    } catch (err) {
      // e.g. the database is unreachable: keep the process alive and try again after a poll.
      this.logger.error({ msg: 'claim failed', err: serializeError(err) }, 'Worker');
      return null;
    }
  }

  private async processJob(job: ClaimedJob): Promise<void> {
    const chunkSize = sliceChunkSize(this.settings.chunkSize, job.lastError);
    const context = { jobId: job.jobId, token: job.leaseToken.slice(0, 8), attempt: job.attempts };
    this.logger.info('job claimed', { ...context, workspaceId: job.workspaceId, cursorSeq: job.cursorSeq, chunkSize }, 'Worker');

    if (isExhausted(job.attempts)) {
      // Reclaimed after its last allowed run died: fail it instead of running it again.
      const exhausted: LastError = {
        message: `attempts ${job.attempts} exceed MAX_ATTEMPTS (${MAX_ATTEMPTS})`,
        code: null,
        category: 'attempts_exhausted',
        previous: job.lastError,
      };
      await this.endLease('job failed: retries exhausted', context, () =>
        failJob(this.pool, job, exhausted, { countAttempt: false }),
      );
      return;
    }

    const sliceStarted = Date.now();
    while (!this.stopping) {
      const chunkStarted = Date.now();
      let step: ChunkStep;
      try {
        step = await this.runChunk(job, chunkSize, context);
      } catch (err) {
        await this.afterFailedChunk(job, err, chunkSize, context);
        return;
      }

      switch (step.kind) {
        case 'interrupted':
          continue;
        case 'progressed':
          await this.pace(step.outcome.moved + step.outcome.skipped + step.outcome.failed, chunkStarted);
          break;
        case 'rescan':
          this.logger.info('cursor reset: pending items found behind it', context, 'Worker');
          break;
        case 'completed':
          this.logger.info('job completed', context, 'Worker');
          return;
        case 'lease_lost':
          this.logger.info('lease lost; stopped without writing', context, 'Worker');
          return;
      }

      // Between chunks: nothing is in flight, so the slice can end here.
      const timeSliceMs = this.settings.timeSliceMs;
      if (timeSliceMs !== undefined && Date.now() - sliceStarted >= timeSliceMs && !this.stopping) {
        await this.endLease('job yielded', { ...context, reason: 'time_slice' }, () => yieldJob(this.pool, job));
        return;
      }
    }
    await this.endLease('job yielded', { ...context, reason: 'stop' }, () => yieldJob(this.pool, job));
  }

  /** Holds the job to its row rate. stop() cuts the pause short; the job then yields. */
  private async pace(rows: number, chunkStarted: number): Promise<void> {
    const rate = this.settings.pacingRowsPerSec;
    if (rate === undefined || this.stopping) return;
    const pauseMs = (rows / rate) * 1000 - (Date.now() - chunkStarted);
    if (pauseMs > 0) await this.sleep(pauseMs);
  }

  /**
   * One chunk, re-run in process when the failure classification says so (failures.ts). Every run is a new transaction that
   * proves the lease again in its fence (processNextChunk rolls back a failed run before it throws),
   * so a lost lease ends the retries at once with 'lease_lost'. Throws when the slice must end.
   */
  private async runChunk(job: ClaimedJob, chunkSize: number, context: Context): Promise<ChunkStep> {
    let mode: ChunkMode = 'set';
    let transactionRetries = 0;
    for (let run = 1; ; run++) {
      if (run > 1 && this.stopping) {
        // The previous run rolled back, so nothing is in flight: yield instead of running it again.
        this.logger.info('stop requested; not re-running the rolled-back chunk', context, 'Worker');
        return { kind: 'interrupted' };
      }
      const started = Date.now();
      try {
        const result = await processNextChunk(
          this.pool,
          job,
          { chunkSize, leaseTtlMs: this.settings.leaseTtlMs, mode },
          this.hooks,
        );
        if (result.kind === 'progressed') {
          this.logger.info('chunk committed', { ...context, ...result.outcome, mode, ms: Date.now() - started }, 'Worker');
        }
        return result;
      } catch (err) {
        const failure = classifyFailure(err);
        if (failure.action === 'row_mode' && mode === 'set') {
          mode = 'row';
          this.logger.warn(
            { msg: 'chunk rolled back on a row error; re-running it in row mode', ...context, ...fields(failure) },
            'Worker',
          );
        } else if (failure.action === 'retry_transaction' && transactionRetries < TRANSACTION_RETRIES) {
          transactionRetries += 1;
          const delayMs = transactionRetryDelayMs();
          this.logger.warn(
            { msg: 'chunk rolled back; retrying it in process', ...context, ...fields(failure), retry: transactionRetries, delayMs },
            'Worker',
          );
          await new Promise((resolve) => setTimeout(resolve, delayMs));
        } else {
          throw err;
        }
      }
    }
  }

  /** The chunk rolled back and cannot be re-run in this slice: retry the job later, or fail it. */
  private async afterFailedChunk(job: ClaimedJob, err: unknown, chunkSize: number, context: Context): Promise<void> {
    const failure = classifyFailure(err);
    const lastError: LastError = {
      message: serializeError(err).message as string,
      code: failure.code,
      category: failure.category,
      ...(failure.constraint ? { constraint: failure.constraint } : {}),
      chunk_size: chunkSize,
    };
    this.logger.error({ msg: 'chunk failed', ...context, ...fields(failure), err: serializeError(err) }, 'Worker');

    if (failure.action === 'fail_job') {
      await this.endLease('job failed: destination stage is invalid', context, () =>
        failJob(this.pool, job, lastError, { countAttempt: false }),
      );
      return;
    }
    const attempt = job.attempts + 1;
    if (isExhausted(attempt)) {
      await this.endLease('job failed: retries exhausted', { ...context, attempts: attempt }, () =>
        failJob(this.pool, job, lastError, { countAttempt: true }),
      );
      return;
    }
    const delayMs = jobRetryDelayMs(attempt);
    const nextChunkSize = sliceChunkSize(this.settings.chunkSize, lastError);
    const scheduled = { ...context, code: failure.code, category: failure.category, attempts: attempt, delayMs, nextChunkSize };
    await this.endLease('job retry scheduled', scheduled, () =>
      requeueForRetry(this.pool, job, lastError, delayMs),
    );
  }

  /** Runs a token-guarded write that ends the lease, and logs what happened. */
  private async endLease(done: string, context: Context, write: () => Promise<boolean>): Promise<void> {
    try {
      const written = await write();
      if (written) this.logger.info(done, context, 'Worker');
      else this.logger.info('lease lost; wrote nothing', { ...context, skipped: done }, 'Worker');
    } catch (err) {
      // The job stays running under this lease, and lease expiry recovers it.
      this.logger.error(
        { msg: 'job state write failed; job left to lease expiry', ...context, skipped: done, err: serializeError(err) },
        'Worker',
      );
    }
  }

  /** Waits for the poll interval, or less if stop() is called. */
  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(done, ms);
      function done(): void {
        clearTimeout(timer);
        resolve();
      }
      this.wakeUp = done;
    });
  }
}

function fields(failure: Failure): Context {
  return { action: failure.action, category: failure.category, code: failure.code, constraint: failure.constraint };
}
