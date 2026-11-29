import { Inject, Injectable } from '@nestjs/common';
import { type Pool } from 'pg';
import { Errors } from '../api/errors';
import { PG_POOL } from '../common/core.module';
import { deriveHealth, type Health, type JobStatus } from './job-health';
import { findJobProgress, type ItemStatus, type JobItem, type JobProgressRow, jobExists, listJobItems } from './job-progress.repository';

/** GET /bulk-moves/:job_id (Section 4). Every value comes from committed rows. */
export interface ProgressResponse {
  job_id: number;
  status: JobStatus;
  health: Health;
  destination_stage_id: number;
  total: number;
  moved: number;
  skipped: number;
  failed: number;
  /** total − moved − skipped − failed. */
  pending: number;
  percent_complete: number;
  /** Items processed per second of the job's run, or null before any progress. */
  rate_per_sec: number | null;
  attempts: number;
  created_at: Date;
  started_at: Date | null;
  last_progress_at: Date | null;
  lease_expires_at: Date | null;
  /** When a pending job-level retry becomes claimable (available_at); null otherwise. */
  next_attempt_at: Date | null;
  finished_at: Date | null;
  last_error: { code: unknown; category: unknown; message: unknown } | null;
  /** For a queued job: the running job of its workspace that holds the workspace's slot. */
  blocked_by_job_id: number | null;
}

export interface ItemsPage {
  data: JobItem[];
  next_cursor: number | null;
}

/**
 * Job progress and item inspection. Runs on the interactive pool (Section 10): short reads that
 * never queue behind submissions (their own pool) or worker transactions (their own processes).
 */
@Injectable()
export class JobProgressService {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async progress(workspaceId: number, jobId: number): Promise<ProgressResponse> {
    const job = await findJobProgress(this.pool, workspaceId, jobId);
    if (!job) throw Errors.jobNotFound();
    return toProgress(job);
  }

  async items(
    workspaceId: number,
    jobId: number,
    page: { afterSeq: number; status: ItemStatus | null; limit: number },
  ): Promise<ItemsPage> {
    if (!(await jobExists(this.pool, workspaceId, jobId))) throw Errors.jobNotFound();
    const rows = await listJobItems(this.pool, jobId, { afterSeq: page.afterSeq, status: page.status, fetch: page.limit + 1 });
    const data = rows.slice(0, page.limit);
    const hasMore = rows.length > page.limit;
    return { data, next_cursor: hasMore ? (data.at(-1)?.seq ?? null) : null };
  }
}

export function toProgress(job: JobProgressRow): ProgressResponse {
  const processed = job.moved + job.skipped + job.failed;
  const health = deriveHealth(
    {
      status: job.status,
      createdAt: job.createdAt,
      lastProgressAt: job.lastProgressAt,
      leaseExpiresAt: job.leaseExpiresAt,
      hasLastError: job.lastError !== null,
    },
    job.now,
    job.blocker,
  );
  return {
    job_id: job.id,
    status: job.status,
    health,
    destination_stage_id: job.destStageId,
    total: job.total,
    moved: job.moved,
    skipped: job.skipped,
    failed: job.failed,
    pending: job.total - processed,
    // A zero-target job is complete by definition.
    percent_complete: job.total === 0 ? 100 : round1((processed / job.total) * 100),
    rate_per_sec: ratePerSec(processed, job.startedAt, job.lastProgressAt),
    attempts: job.attempts,
    created_at: job.createdAt,
    started_at: job.startedAt,
    last_progress_at: job.lastProgressAt,
    lease_expires_at: job.leaseExpiresAt,
    next_attempt_at: job.status === 'queued' && job.lastError !== null ? job.availableAt : null,
    finished_at: job.finishedAt,
    last_error: job.lastError === null ? null : publicError(job.lastError),
    blocked_by_job_id: job.blockerId,
  };
}

/** The operator-facing part of last_error; chunk_size and nested causes stay internal. */
function publicError(error: Record<string, unknown>): ProgressResponse['last_error'] {
  return { code: error.code ?? null, category: error.category ?? null, message: error.message ?? null };
}

/** (moved + skipped + failed) / (last_progress_at − started_at), Section 4. */
function ratePerSec(processed: number, startedAt: Date | null, lastProgressAt: Date | null): number | null {
  if (!startedAt || !lastProgressAt || processed === 0) return null;
  const seconds = (lastProgressAt.getTime() - startedAt.getTime()) / 1000;
  return seconds > 0 ? round1(processed / seconds) : null;
}

function round1(value: number): number {
  return Math.round(value * 10) / 10;
}
