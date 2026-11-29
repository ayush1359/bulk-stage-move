import { type Queryable, toSafeInt } from '../database/database';
import { type Blocker, type JobStatus } from './job-health';

/**
 * Reads for GET /bulk-moves/:job_id and /items. Plain SELECTs outside any explicit transaction:
 * under MVCC they never wait on a chunk's row locks, and each sees only committed state, so a
 * chunk in flight is either wholly visible (committed) or not at all.
 */

export interface JobProgressRow {
  id: number;
  status: JobStatus;
  destStageId: number;
  total: number;
  moved: number;
  skipped: number;
  failed: number;
  attempts: number;
  createdAt: Date;
  startedAt: Date | null;
  lastProgressAt: Date | null;
  leaseExpiresAt: Date | null;
  availableAt: Date;
  finishedAt: Date | null;
  lastError: Record<string, unknown> | null;
  blockerId: number | null;
  blocker: Blocker | null;
  /** The database clock at the moment of the read: health is judged against it. */
  now: Date;
}

/**
 * The job row (scoped to the workspace, so another workspace's job is simply absent) and, for a
 * queued job, the running job of its workspace, found through bj_one_running_per_ws.
 */
export async function findJobProgress(db: Queryable, workspaceId: number, jobId: number): Promise<JobProgressRow | null> {
  const { rows } = await db.query<{
    id: string;
    status: JobStatus;
    dest_stage_id: string;
    total_count: number;
    moved_count: number;
    skipped_count: number;
    failed_count: number;
    attempts: number;
    created_at: Date;
    started_at: Date | null;
    last_progress_at: Date | null;
    lease_expires_at: Date | null;
    available_at: Date;
    finished_at: Date | null;
    last_error: unknown;
    blocker_id: string | null;
    blocker_created_at: Date | null;
    blocker_last_progress_at: Date | null;
    blocker_lease_expires_at: Date | null;
    db_now: Date;
  }>(
    `SELECT j.id, j.status, j.dest_stage_id, j.total_count, j.moved_count, j.skipped_count, j.failed_count,
            j.attempts, j.created_at, j.started_at, j.last_progress_at, j.lease_expires_at, j.available_at,
            j.finished_at, j.last_error,
            b.id AS blocker_id, b.created_at AS blocker_created_at, b.last_progress_at AS blocker_last_progress_at,
            b.lease_expires_at AS blocker_lease_expires_at,
            now() AS db_now
       FROM bulk_jobs j
       LEFT JOIN LATERAL (
              SELECT r.id, r.created_at, r.last_progress_at, r.lease_expires_at
                FROM bulk_jobs r
               WHERE r.workspace_id = j.workspace_id AND r.status = 'running'
            ) b ON j.status = 'queued'
      WHERE j.workspace_id = $1 AND j.id = $2`,
    [workspaceId, jobId],
  );
  const row = rows[0];
  if (!row) return null;
  return {
    id: toSafeInt(row.id),
    status: row.status,
    destStageId: toSafeInt(row.dest_stage_id),
    total: row.total_count,
    moved: row.moved_count,
    skipped: row.skipped_count,
    failed: row.failed_count,
    attempts: row.attempts,
    createdAt: row.created_at,
    startedAt: row.started_at,
    lastProgressAt: row.last_progress_at,
    leaseExpiresAt: row.lease_expires_at,
    availableAt: row.available_at,
    finishedAt: row.finished_at,
    lastError: isRecord(row.last_error) ? row.last_error : null,
    blockerId: row.blocker_id === null ? null : toSafeInt(row.blocker_id),
    blocker:
      row.blocker_id === null || row.blocker_created_at === null
        ? null
        : {
            createdAt: row.blocker_created_at,
            lastProgressAt: row.blocker_last_progress_at,
            leaseExpiresAt: row.blocker_lease_expires_at,
          },
    now: row.db_now,
  };
}

export async function jobExists(db: Queryable, workspaceId: number, jobId: number): Promise<boolean> {
  const { rowCount } = await db.query('SELECT 1 FROM bulk_jobs WHERE workspace_id = $1 AND id = $2', [workspaceId, jobId]);
  return rowCount === 1;
}

export type ItemStatus = 'pending' | 'moved' | 'skipped' | 'failed';

export interface JobItem {
  seq: number;
  opportunity_id: number;
  status: ItemStatus;
  reason: string | null;
  processed_at: Date | null;
}

/**
 * One keyset page of a job's items, in seq order: a range scan of the (job_id, seq) primary key
 * starting after `afterSeq` (Section 11), never OFFSET. A status filter is applied during that same
 * scan. The caller has already checked that the job belongs to the workspace.
 */
export async function listJobItems(
  db: Queryable,
  jobId: number,
  page: { afterSeq: number; status: ItemStatus | null; fetch: number },
): Promise<JobItem[]> {
  const { rows } = await db.query<{
    seq: number;
    opportunity_id: string;
    status: ItemStatus;
    reason: string | null;
    processed_at: Date | null;
  }>(
    `SELECT seq, opportunity_id, status, reason, processed_at
       FROM bulk_job_items
      WHERE job_id = $1 AND seq > $2 AND ($3::text IS NULL OR status = $3)
      ORDER BY seq
      LIMIT $4`,
    [jobId, page.afterSeq, page.status, page.fetch],
  );
  return rows.map((r) => ({ ...r, opportunity_id: toSafeInt(r.opportunity_id) }));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
