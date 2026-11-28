import { type Pool } from 'pg';
import { type JsonLogger, serializeError } from '../common/logger';
import { claimJob, type ClaimedJob } from './claim';
import { type ChunkResult, type ChunkSettings, processNextChunk } from './chunk';

export interface WorkerSettings extends ChunkSettings {
  workerId: string;
  pollIntervalMs: number;
}

/**
 * One job loop per worker replica (D2, D13): claim a job, run its chunks until it completes or
 * the lease is lost, then poll again. Polling alone is sufficient; nothing is pushed to the worker.
 *
 * The loop holds no authoritative state. The job it works on is identified by a lease that every
 * chunk re-proves in the database, and all progress lives in committed rows.
 *
 * Deferred to later milestones (Section 19): job-level retry with backoff, MAX_ATTEMPTS, row mode,
 * time slicing and pacing, and yielding on SIGTERM (M6/M7). Until then a chunk error rolls back,
 * is logged, and the job is left to its lease: when the lease expires, any worker reclaims it.
 */
export class JobWorker {
  private stopping = false;
  private loop: Promise<void> | undefined;
  private wakeUp: (() => void) | undefined;

  constructor(
    private readonly pool: Pool,
    private readonly settings: WorkerSettings,
    private readonly logger: JsonLogger,
  ) {}

  start(): void {
    this.loop ??= this.run();
  }

  /** Stops claiming and starting chunks; resolves once an in-flight chunk has finished. */
  async stop(): Promise<void> {
    this.stopping = true;
    this.wakeUp?.();
    await this.loop;
  }

  private async run(): Promise<void> {
    while (!this.stopping) {
      const job = await this.claimNextJob();
      if (job) {
        await this.processJob(job);
      } else {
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
    const context = { jobId: job.jobId, token: job.leaseToken.slice(0, 8), attempt: job.attempts };
    this.logger.info('job claimed', { ...context, workspaceId: job.workspaceId, cursorSeq: job.cursorSeq }, 'Worker');

    while (!this.stopping) {
      const started = Date.now();
      let result: ChunkResult;
      try {
        result = await processNextChunk(this.pool, job, this.settings);
      } catch (err) {
        // The chunk rolled back: no partial effect. Leave the job to its lease (see class comment).
        this.logger.error({ msg: 'chunk failed; job left to lease expiry', ...context, err: serializeError(err) }, 'Worker');
        return;
      }

      switch (result.kind) {
        case 'progressed':
          this.logger.info('chunk committed', { ...context, ...result.outcome, ms: Date.now() - started }, 'Worker');
          continue;
        case 'rescan':
          this.logger.info('cursor reset: pending items found behind it', context, 'Worker');
          continue;
        case 'completed':
          this.logger.info('job completed', context, 'Worker');
          return;
        case 'lease_lost':
          this.logger.info('lease lost; stopped without writing', context, 'Worker');
          return;
      }
    }
    this.logger.info('stopping between chunks; job left to lease expiry', context, 'Worker');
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
