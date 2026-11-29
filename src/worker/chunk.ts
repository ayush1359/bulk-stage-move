import { type Pool, type PoolClient } from 'pg';
import { type Queryable, guardCheckedOutClient, toSafeInt } from '../database/database';
import { classifyFailure, isIntegrityViolation, RowConstraintError, type RowStep } from './failures';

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
  /** Items failed by a permanent row error; only row mode produces them. */
  failed: number;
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

/**
 * `set`: steps (c) and (d) run as one statement each for the whole chunk (the normal path).
 * `row`: the same chunk, one SAVEPOINT per item, after a class 23 error from one row (Section 6).
 */
export type ChunkMode = 'set' | 'row';

export interface ChunkSettings {
  chunkSize: number;
  leaseTtlMs: number;
  mode?: ChunkMode;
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

    const apply = settings.mode === 'row' ? applyChunkRowByRow : applyChunk;
    const result: ChunkResult =
      items.length > 0 ? { kind: 'progressed', outcome: await apply(client, job, items) } : await completeOrRescan(client, job);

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

  const movedIds = await attributeRowErrors('cas', () => moveMatchingOpportunities(tx, job, items));

  const transitions = await attributeRowErrors('transitions', () => insertBulkTransitions(tx, job, seqs, movedIds));
  assertOneTransitionPerMove(job, movedIds.length, transitions);

  const outcome = await recordItemOutcomes(tx, job, seqs, movedIds);
  assertMovesRecorded(job, movedIds.length, outcome.moved);

  const lastSeq = Math.max(...seqs);
  const counted = { ...outcome, failed: 0 };
  await recordProgress(tx, job, counted, lastSeq);
  return { ...counted, firstSeq: Math.min(...seqs), lastSeq };
}

/**
 * Row mode (Section 6): the chunk again, after its set-based attempt rolled back on a class 23
 * error from one row. Each item's CAS and transition run under their own SAVEPOINT. An item whose
 * write raises a row error is rolled back to its savepoint, so neither its move nor its transition
 * survives, and it becomes failed with reason = SQLSTATE. Every other item gets its normal outcome.
 * Outcomes, counters and cursor then commit together, exactly as in set mode.
 *
 * Only row errors are absorbed. Anything else (a lock timeout, a broken connection, the destination
 * stage failing its FK, a transition that already existed) still fails the whole chunk.
 */
export async function applyChunkRowByRow(tx: Queryable, job: FencedJob, items: PendingItem[]): Promise<ChunkOutcome> {
  const movedIds: number[] = [];
  const failures: { seq: number; reason: string }[] = [];

  for (const item of items) {
    await tx.query('SAVEPOINT bulk_item');
    try {
      const moved = await attributeRowErrors('cas', () => moveMatchingOpportunities(tx, job, [item]));
      const transitions = await attributeRowErrors('transitions', () =>
        insertBulkTransitions(tx, job, [item.seq], moved),
      );
      assertOneTransitionPerMove(job, moved.length, transitions);
      await tx.query('RELEASE SAVEPOINT bulk_item');
      movedIds.push(...moved);
    } catch (err) {
      if (!(err instanceof RowConstraintError) || classifyFailure(err).action !== 'row_mode') throw err;
      await tx.query('ROLLBACK TO SAVEPOINT bulk_item');
      await tx.query('RELEASE SAVEPOINT bulk_item');
      failures.push({ seq: item.seq, reason: err.code });
    }
  }

  const failed = await recordFailedItems(tx, job, failures);
  const failedSeqs = new Set(failures.map((f) => f.seq));
  const seqs = items.map((i) => i.seq);
  const outcome = await recordItemOutcomes(
    tx,
    job,
    seqs.filter((seq) => !failedSeqs.has(seq)),
    movedIds,
  );
  assertMovesRecorded(job, movedIds.length, outcome.moved);

  const lastSeq = Math.max(...seqs);
  const counted = { ...outcome, failed };
  await recordProgress(tx, job, counted, lastSeq);
  return { ...counted, firstSeq: Math.min(...seqs), lastSeq };
}

/**
 * Runs step (c) or (d) and marks a class 23 error it raises as attributable to the items it wrote,
 * which is what makes the chunk eligible for row mode. Other errors pass through unchanged.
 */
async function attributeRowErrors<T>(step: RowStep, run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } catch (err) {
    throw isIntegrityViolation(err) ? new RowConstraintError(step, err) : err;
  }
}

function assertOneTransitionPerMove(job: FencedJob, moved: number, transitions: number): void {
  if (transitions !== moved) {
    // A transition already existed for a deal this chunk just moved: the state is inconsistent.
    throw new Error(`job ${job.jobId}: moved ${moved} opportunities but inserted ${transitions} transitions`);
  }
}

function assertMovesRecorded(job: FencedJob, moved: number, recorded: number): void {
  if (recorded !== moved) {
    // Every deal moved here must have its pending item marked moved in the same transaction.
    throw new Error(`job ${job.jobId}: moved ${moved} opportunities but recorded ${recorded} moves`);
  }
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

/** (e, row mode) Items whose row error was rolled back to their savepoint: terminal, never moved. */
async function recordFailedItems(
  tx: Queryable,
  job: FencedJob,
  failures: { seq: number; reason: string }[],
): Promise<number> {
  if (failures.length === 0) return 0;
  const { rowCount } = await tx.query(
    `UPDATE bulk_job_items i
        SET status = 'failed', reason = f.reason, processed_at = now()
       FROM unnest($2::int[], $3::text[]) AS f(seq, reason)
      WHERE i.job_id = $1 AND i.seq = f.seq AND i.status = 'pending'`,
    [job.jobId, failures.map((f) => f.seq), failures.map((f) => f.reason)],
  );
  if (rowCount !== failures.length) {
    throw new Error(`job ${job.jobId}: ${failures.length} items failed but ${rowCount} were recorded`);
  }
  return failures.length;
}

/**
 * (f) Counters and cursor, in the same transaction as the outcomes they count (I12, I13).
 * A committed chunk also clears last_error: from here on last_error describes only the failure
 * behind a pending job-level retry (health `retrying`, Section 9), and the reduced chunk size it
 * carries lasts until the first chunk commits; the slice after that runs at the configured size.
 */
async function recordProgress(
  tx: Queryable,
  job: FencedJob,
  outcome: { moved: number; skipped: number; failed: number },
  lastSeq: number,
): Promise<void> {
  const { rowCount } = await tx.query(
    `UPDATE bulk_jobs
        SET moved_count = moved_count + $3,
            skipped_count = skipped_count + $4,
            failed_count = failed_count + $5,
            cursor_seq = GREATEST(cursor_seq, $6),
            last_progress_at = now(),
            last_error = NULL
      WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [job.jobId, job.leaseToken, outcome.moved, outcome.skipped, outcome.failed, lastSeq],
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
        SET status = 'completed', finished_at = now(), lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL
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
