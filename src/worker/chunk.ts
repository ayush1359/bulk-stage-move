import { type Pool, type PoolClient } from 'pg';
import { type Queryable, guardCheckedOutClient, toSafeInt } from '../database/database';

/**
 * The chunk transaction (Section 6): the worker's only write path, and the unit of atomicity.
 * One READ COMMITTED transaction proves ownership, moves the next pending items, records their
 * transitions, outcomes and counters, and commits all of it or none of it (I8, I9).
 *
 * Nothing here trusts memory: ownership is re-proven by the lease token, the work list is read
 * from bulk_job_items, and progress is the committed counters.
 */

export interface Lease {
  jobId: number;
  leaseToken: string;
}

/** The job as the fence returned it: ownership just proven, row locked until COMMIT. */
export interface FencedJob extends Lease {
  workspaceId: number;
  destStageId: number;
  cursorSeq: number;
}

export interface PendingItem {
  seq: number;
  opportunityId: number;
  expectedVersion: number;
  fromStageId: number;
}

export interface ChunkOutcome {
  moved: number;
  skipped: number;
  firstSeq: number;
  lastSeq: number;
}

export type ChunkResult =
  | { kind: 'progressed'; outcome: ChunkOutcome }
  | { kind: 'completed' }
  /** Pending items were found behind the cursor; it was reset to 0 and the next chunk rescans. */
  | { kind: 'rescan' }
  /** The lease no longer matches: another worker owns the job. Nothing was written. */
  | { kind: 'lease_lost' };

export interface ChunkSettings {
  chunkSize: number;
  leaseTtlMs: number;
}

/**
 * Test seams (Section 13). Each hook is optional and awaited, so a test can pause, throw, or act on
 * the worker's backend at a precise point. Without hooks the chunk runs exactly as in production.
 */
export interface ChunkHooks {
  /** Before the chunk takes a connection or opens a transaction: the worker holds nothing. */
  beforeFence?: (lease: Lease) => void | Promise<void>;
  /** Inside the transaction, after the fence and the fetch, before any opportunity is touched. */
  afterFetch?: (point: { lease: Lease; backendPid: number; items: number }) => void | Promise<void>;
  /** Inside the transaction, after every write, immediately before COMMIT. */
  beforeCommit?: (point: { lease: Lease; backendPid: number }) => void | Promise<void>;
}

/** Runs one chunk transaction for the leased job. */
export async function processNextChunk(
  pool: Pool,
  lease: Lease,
  settings: ChunkSettings,
  hooks: ChunkHooks = {},
): Promise<ChunkResult> {
  await hooks.beforeFence?.(lease);
  const client: PoolClient = await pool.connect();
  const unguard = guardCheckedOutClient(client);
  let broken: Error | undefined;
  try {
    await client.query('BEGIN');
    // A live worker renews well within the lease; it never waits long behind a user's row lock.
    await client.query("SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '10s'");

    // (a) Fence + renew. 0 rows: the lease is gone, so this transaction writes nothing.
    const job = await fenceAndRenew(client, lease, settings.leaseTtlMs);
    if (!job) {
      await client.query('ROLLBACK');
      return { kind: 'lease_lost' };
    }

    // (b) The next pending items after the cursor; none left means try to complete.
    const items = await fetchPendingItems(client, job, settings.chunkSize);
    // Only tests pass hooks; only then is the backend pid looked up.
    const backendPid = hooks.afterFetch || hooks.beforeCommit ? await currentBackendPid(client) : 0;
    await hooks.afterFetch?.({ lease, backendPid, items: items.length });

    const result: ChunkResult =
      items.length > 0
        ? { kind: 'progressed', outcome: await applyChunk(client, job, items) }
        : await completeOrRescan(client, job);

    await hooks.beforeCommit?.({ lease, backendPid });
    // (g) Everything above becomes durable together.
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch((rollbackErr: unknown) => {
      broken = rollbackErr instanceof Error ? rollbackErr : new Error(String(rollbackErr));
    });
    throw err;
  } finally {
    unguard();
    client.release(broken);
  }
}

async function currentBackendPid(tx: Queryable): Promise<number> {
  const { rows } = await tx.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
  return rows[0]?.pid ?? 0;
}

/**
 * (a) Proves ownership and renews the lease. The UPDATE also locks the job row until COMMIT, so
 * no other session can change this job's state while the chunk runs (I11).
 */
async function fenceAndRenew(tx: Queryable, lease: Lease, leaseTtlMs: number): Promise<FencedJob | null> {
  const { rows } = await tx.query<{ workspace_id: string; dest_stage_id: string; cursor_seq: number }>(
    `UPDATE bulk_jobs
        SET lease_expires_at = now() + $3 * interval '1 millisecond'
      WHERE id = $1 AND lease_token = $2 AND status = 'running'
      RETURNING workspace_id, dest_stage_id, cursor_seq`,
    [lease.jobId, lease.leaseToken, leaseTtlMs],
  );
  const row = rows[0];
  if (!row) return null;
  return {
    ...lease,
    workspaceId: toSafeInt(row.workspace_id),
    destStageId: toSafeInt(row.dest_stage_id),
    cursorSeq: row.cursor_seq,
  };
}

/** (b) A primary-key range scan of (job_id, seq) starting after the cursor. */
export async function fetchPendingItems(tx: Queryable, job: FencedJob, limit: number): Promise<PendingItem[]> {
  const { rows } = await tx.query<{
    seq: number;
    opportunity_id: string;
    expected_version: number;
    from_stage_id: string;
  }>(
    `SELECT seq, opportunity_id, expected_version, from_stage_id
       FROM bulk_job_items
      WHERE job_id = $1 AND seq > $2 AND status = 'pending'
      ORDER BY seq
      LIMIT $3`,
    [job.jobId, job.cursorSeq, limit],
  );
  return rows.map((r) => ({
    seq: r.seq,
    opportunityId: toSafeInt(r.opportunity_id),
    expectedVersion: r.expected_version,
    fromStageId: toSafeInt(r.from_stage_id),
  }));
}

/**
 * Steps (c) to (f) for fetched items, inside the caller's transaction. Exported so tests can run
 * a chunk under a test-controlled transaction (T8); production calls it only after the fence.
 */
export async function applyChunk(tx: Queryable, job: FencedJob, items: PendingItem[]): Promise<ChunkOutcome> {
  const seqs = items.map((i) => i.seq);

  const movedIds = await moveMatchingOpportunities(tx, job, items);

  const transitions = await insertBulkTransitions(tx, job, seqs, movedIds);
  if (transitions !== movedIds.length) {
    // A transition already existed for a deal this chunk just moved: the state is inconsistent.
    throw new Error(
      `job ${job.jobId}: moved ${movedIds.length} opportunities but inserted ${transitions} transitions`,
    );
  }

  const outcome = await recordItemOutcomes(tx, job, seqs, movedIds);
  if (outcome.moved !== movedIds.length) {
    // Every deal moved here must have its pending item marked moved in the same transaction.
    throw new Error(`job ${job.jobId}: moved ${movedIds.length} opportunities but recorded ${outcome.moved} moves`);
  }

  const lastSeq = Math.max(...seqs);
  await recordProgress(tx, job, outcome, lastSeq);
  return { ...outcome, firstSeq: Math.min(...seqs), lastSeq };
}

/**
 * (c) Compare-and-set: a deal moves only if its version AND stage still equal the snapshot (I6).
 * Any write since the snapshot bumped the version, so that deal drops out: manual edits win (I7).
 * If a user transaction holds a row, READ COMMITTED waits (up to lock_timeout) and re-checks the
 * WHERE clause against the committed new version, which then no longer matches.
 */
async function moveMatchingOpportunities(tx: Queryable, job: FencedJob, items: PendingItem[]): Promise<number[]> {
  const { rows } = await tx.query<{ id: string }>(
    `UPDATE opportunities o
        SET stage_id = $2, version = o.version + 1, updated_at = now()
       FROM unnest($3::bigint[], $4::int[], $5::bigint[]) AS t(id, expected_version, from_stage_id)
      WHERE o.workspace_id = $1
        AND o.id = t.id
        AND o.version = t.expected_version
        AND o.stage_id = t.from_stage_id
      RETURNING o.id`,
    [
      job.workspaceId,
      job.destStageId,
      items.map((i) => i.opportunityId),
      items.map((i) => i.expectedVersion),
      items.map((i) => i.fromStageId),
    ],
  );
  return rows.map((r) => toSafeInt(r.id));
}

/**
 * (d) One bulk transition per moved deal, from its snapshot stage. st_bulk_once makes a second
 * transition for the same (job, deal) impossible (I10); the caller treats a conflict as an error.
 */
async function insertBulkTransitions(
  tx: Queryable,
  job: FencedJob,
  seqs: number[],
  movedIds: number[],
): Promise<number> {
  if (movedIds.length === 0) return 0;
  const { rowCount } = await tx.query(
    `INSERT INTO stage_transitions
            (workspace_id, opportunity_id, from_stage_id, to_stage_id, source, bulk_job_id)
     SELECT $1, i.opportunity_id, i.from_stage_id, $2, 'bulk', $3
       FROM bulk_job_items i
      WHERE i.job_id = $3 AND i.seq = ANY($4::int[]) AND i.opportunity_id = ANY($5::bigint[])
     ON CONFLICT (bulk_job_id, opportunity_id) WHERE bulk_job_id IS NOT NULL DO NOTHING`,
    [job.workspaceId, job.destStageId, job.jobId, seqs, movedIds],
  );
  return rowCount ?? 0;
}

/**
 * (e) Each pending item gets exactly one terminal outcome (I5): moved, or skipped because its deal
 * changed since the snapshot or no longer exists. `status = 'pending'` makes the write one-way, and
 * the counts come from the rows actually changed, never from the number fetched (I12).
 */
async function recordItemOutcomes(
  tx: Queryable,
  job: FencedJob,
  seqs: number[],
  movedIds: number[],
): Promise<{ moved: number; skipped: number }> {
  const { rows } = await tx.query<{ status: 'moved' | 'skipped' }>(
    `UPDATE bulk_job_items i
        SET status = CASE WHEN i.opportunity_id = ANY($4::bigint[]) THEN 'moved' ELSE 'skipped' END,
            reason = CASE WHEN i.opportunity_id = ANY($4::bigint[]) THEN NULL
                          WHEN EXISTS (SELECT 1 FROM opportunities o
                                        WHERE o.workspace_id = $2 AND o.id = i.opportunity_id)
                          THEN 'modified_since_snapshot'
                          ELSE 'not_found' END,
            processed_at = now()
      WHERE i.job_id = $1 AND i.seq = ANY($3::int[]) AND i.status = 'pending'
      RETURNING i.status`,
    [job.jobId, job.workspaceId, seqs, movedIds],
  );
  const moved = rows.filter((r) => r.status === 'moved').length;
  return { moved, skipped: rows.length - moved };
}

/** (f) Counters and cursor, in the same transaction as the outcomes they count (I12, I13). */
async function recordProgress(
  tx: Queryable,
  job: FencedJob,
  outcome: { moved: number; skipped: number },
  lastSeq: number,
): Promise<void> {
  const { rowCount } = await tx.query(
    `UPDATE bulk_jobs
        SET moved_count = moved_count + $3,
            skipped_count = skipped_count + $4,
            cursor_seq = GREATEST(cursor_seq, $5),
            last_progress_at = now()
      WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [job.jobId, job.leaseToken, outcome.moved, outcome.skipped, lastSeq],
  );
  if (rowCount !== 1) throw new Error(`job ${job.jobId}: progress write did not match the lease`);
}

/**
 * No pending item after the cursor. Completion is decided by a full check over every item, never
 * by the cursor (I14). If pending items remain, the cursor was wrong: reset it and rescan. A wrong
 * cursor costs a rescan, never a skipped item (D7).
 */
async function completeOrRescan(tx: Queryable, job: FencedJob): Promise<ChunkResult> {
  const completed = await tx.query(
    `UPDATE bulk_jobs
        SET status = 'completed', finished_at = now(), lease_token = NULL, lease_expires_at = NULL
      WHERE id = $1 AND lease_token = $2 AND status = 'running'
        AND NOT EXISTS (SELECT 1 FROM bulk_job_items WHERE job_id = $1 AND status = 'pending')`,
    [job.jobId, job.leaseToken],
  );
  if (completed.rowCount === 1) return { kind: 'completed' };

  if (job.cursorSeq === 0) {
    // A scan from the start found nothing, yet the job cannot complete: never loop on that.
    throw new Error(`job ${job.jobId}: cannot complete although no pending item was found from seq 0`);
  }
  const reset = await tx.query(
    "UPDATE bulk_jobs SET cursor_seq = 0 WHERE id = $1 AND lease_token = $2 AND status = 'running'",
    [job.jobId, job.leaseToken],
  );
  if (reset.rowCount !== 1) throw new Error(`job ${job.jobId}: cursor reset did not match the lease`);
  return { kind: 'rescan' };
}
