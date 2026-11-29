import { type INestApplication } from '@nestjs/common';
import { Client, type Pool } from 'pg';
import { claimJob, type ClaimedJob } from '../src/worker/claim';
import { type ChunkHooks, type ChunkSettings, processNextChunk } from '../src/worker/chunk';
import { RowConstraintError } from '../src/worker/failures';
import { MAX_ATTEMPTS } from '../src/worker/retry-policy';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import {
  ALL_TRUE,
  gate,
  invariants,
  jobWithDeals,
  type LoggedLine,
  makeDue,
  parkActiveJobs,
  runSlice,
  workerPool,
} from './worker-harness';

const SETTINGS: ChunkSettings = { chunkSize: 500, leaseTtlMs: 30_000 };

/**
 * M6 (Section 19): recovery and retries against a real PostgreSQL. Each failure is a real database
 * condition (a deadlock, a lock or statement timeout, a constraint raised by a trigger, a foreign
 * key) or a real SQLSTATE raised from a test-only trigger where the condition itself cannot be
 * produced on demand (40001 under READ COMMITTED). Every scenario ends with the invariant query.
 */
describe('worker recovery and retries', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  const pools: Pool[] = [];
  const clients: Client[] = [];

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
  });
  afterAll(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => undefined)));
    await Promise.all(pools.map((p) => p.end()));
    await app?.close();
    await fx?.close();
  });
  beforeEach(() => parkActiveJobs(fx.sql));

  function poolFor(worker: string): Pool {
    const pool = workerPool(fx.db.url, worker);
    pools.push(pool);
    return pool;
  }

  async function session(): Promise<{ client: Client; pid: number }> {
    const client = new Client({ connectionString: fx.db.url });
    await client.connect();
    clients.push(client);
    const { rows } = await client.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
    return { client, pid: rows[0]?.pid ?? 0 };
  }

  async function jobRow(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  async function itemOutcomes(jobId: number): Promise<Record<string, number>> {
    const { rows } = await fx.sql.query<{ outcome: string; n: number }>(
      `SELECT status || coalesce(':' || reason, '') AS outcome, count(*)::int AS n
         FROM bulk_job_items WHERE job_id = $1 GROUP BY 1`,
      [jobId],
    );
    return Object.fromEntries(rows.map((r) => [r.outcome, r.n]));
  }

  async function bulkTransitionsFor(jobId: number): Promise<number[]> {
    const { rows } = await fx.sql.query<{ opp: number }>(
      'SELECT opportunity_id::int AS opp FROM stage_transitions WHERE bulk_job_id = $1 ORDER BY 1',
      [jobId],
    );
    return rows.map((r) => r.opp);
  }

  async function deal(id: number): Promise<{ stage: number; version: number } | undefined> {
    const { rows } = await fx.sql.query<{ stage: number; version: number }>(
      'SELECT stage_id::int AS stage, version FROM opportunities WHERE id = $1',
      [id],
    );
    return rows[0];
  }

  /** Everything a chunk can change except the job row's lease and retry fields. */
  async function effects(jobId: number) {
    const job = await fx.sql.query(
      'SELECT moved_count, skipped_count, failed_count, cursor_seq, last_progress_at FROM bulk_jobs WHERE id = $1',
      [jobId],
    );
    const items = await fx.sql.query('SELECT seq, status, reason, processed_at FROM bulk_job_items WHERE job_id = $1 ORDER BY seq', [
      jobId,
    ]);
    const opportunities = await fx.sql.query(
      `SELECT o.id, o.stage_id, o.version, o.updated_at FROM opportunities o
         JOIN bulk_job_items i ON i.opportunity_id = o.id WHERE i.job_id = $1 ORDER BY o.id`,
      [jobId],
    );
    const transitions = await fx.sql.query(
      `SELECT t.* FROM stage_transitions t
         JOIN bulk_job_items i ON i.opportunity_id = t.opportunity_id WHERE i.job_id = $1 ORDER BY t.id`,
      [jobId],
    );
    return { job: job.rows[0], items: items.rows, opportunities: opportunities.rows, transitions: transitions.rows };
  }

  async function claim(pool: Pool, worker: string, jobId: number): Promise<ClaimedJob> {
    const claimed = await claimJob(pool, worker, SETTINGS.leaseTtlMs);
    expect(claimed?.jobId).toBe(jobId);
    return claimed!;
  }

  async function waitUntilBlocked(pid: number, blockerPid: number): Promise<void> {
    const deadline = Date.now() + 5_000;
    for (;;) {
      const { rows } = await fx.sql.query<{ blocked_by: number[]; wait: string | null }>(
        'SELECT pg_blocking_pids(pid) AS blocked_by, wait_event_type AS wait FROM pg_stat_activity WHERE pid = $1',
        [pid],
      );
      if (rows[0]?.wait === 'Lock' && rows[0].blocked_by.includes(blockerPid)) return;
      if (Date.now() > deadline) throw new Error(`backend ${pid} never blocked on ${blockerPid}`);
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  /** Installs a test-only trigger for the duration of `run`. `body` is the plpgsql function body. */
  async function withTrigger<T>(name: string, definition: { body: string; on: string }, run: () => Promise<T>): Promise<T> {
    await fx.sql.query(`CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ ${definition.body} $$`);
    await fx.sql.query(`CREATE TRIGGER ${name} ${definition.on} EXECUTE FUNCTION ${name}()`);
    try {
      return await run();
    } finally {
      await fx.sql.query(`DROP TRIGGER ${name} ON ${definition.on.split(' ON ')[1]!.split(' ')[0]}; DROP FUNCTION ${name}()`);
    }
  }

  /**
   * Raises `sqlstate` from every UPDATE statement on opportunities until it has fired `times` times.
   * The count lives in a sequence because nextval() survives the rollback of the failing chunk.
   */
  function failOpportunityUpdates<T>(name: string, sqlstate: string, times: number, run: () => Promise<T>): Promise<T> {
    return fx.sql.query(`CREATE SEQUENCE ${name}_count`).then(async () => {
      try {
        return await withTrigger(
          name,
          {
            body: `BEGIN
                     IF nextval('${name}_count') <= ${times} THEN
                       RAISE EXCEPTION 'injected %', '${sqlstate}' USING ERRCODE = '${sqlstate}';
                     END IF;
                     RETURN NULL;
                   END`,
            on: 'BEFORE UPDATE ON opportunities FOR EACH STATEMENT',
          },
          run,
        );
      } finally {
        await fx.sql.query(`DROP SEQUENCE ${name}_count`);
      }
    });
  }

  const msgs = (lines: LoggedLine[]) => lines.map((l) => l.msg);
  const named = (lines: LoggedLine[], msg: string) => lines.filter((l) => l.msg === msg);

  it('the destination-stage FKs the classifier relies on exist under the expected names', async () => {
    const { rows } = await fx.sql.query<{ name: string; def: string }>(
      `SELECT conname AS name, pg_get_constraintdef(oid) AS def FROM pg_constraint
        WHERE conname IN ('opportunities_workspace_id_stage_id_fkey', 'stage_transitions_workspace_id_to_stage_id_fkey')
        ORDER BY 1`,
    );
    expect(rows).toEqual([
      { name: 'opportunities_workspace_id_stage_id_fkey', def: 'FOREIGN KEY (workspace_id, stage_id) REFERENCES stages(workspace_id, id)' },
      {
        name: 'stage_transitions_workspace_id_to_stage_id_fkey',
        def: 'FOREIGN KEY (workspace_id, to_stage_id) REFERENCES stages(workspace_id, id)',
      },
    ]);
  });

  // ---------------------------------------------------------------------------------------------
  describe('in-process retries (40P01, 40001)', () => {
    it('a real deadlock (40P01) re-runs the chunk in a new transaction with a fresh fence; attempts unchanged', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 3);
      const user = await session();
      await user.client.query('BEGIN');
      // The user session must not be the one to detect the deadlock, so the worker becomes the victim.
      await user.client.query("SET LOCAL deadlock_timeout = '10s'");
      await user.client.query('SELECT 1 FROM opportunities WHERE id = $1 FOR UPDATE', [deals[1]]);

      const runs: { pid: number; xactStart: Date }[] = [];
      const firstFetch = gate();
      const hooks: ChunkHooks = {
        afterFetch: async ({ backendPid }) => {
          const { rows } = await fx.sql.query<{ xact_start: Date }>('SELECT xact_start FROM pg_stat_activity WHERE pid = $1', [
            backendPid,
          ]);
          runs.push({ pid: backendPid, xactStart: rows[0]!.xact_start });
          if (runs.length === 1) firstFetch.open();
        },
      };
      const slice = runSlice(fx.db.url, 'deadlock', {}, hooks);

      await firstFetch.opened;
      await waitUntilBlocked(runs[0]!.pid, user.pid); // the worker's CAS waits on the user's row lock
      // The user now waits on the job row, which the worker's fence holds: a real cycle. After
      // deadlock_timeout (1s) the worker detects it and PostgreSQL aborts the worker's transaction.
      await user.client.query('SELECT 1 FROM bulk_jobs WHERE id = $1 FOR UPDATE', [jobId]);
      await user.client.query('ROLLBACK');
      const lines = await slice;

      const retries = named(lines, 'chunk rolled back; retrying it in process');
      expect(retries).toEqual([expect.objectContaining({ code: '40P01', category: 'transaction_conflict', retry: 1 })]);
      expect(retries[0]!.delayMs).toBeGreaterThanOrEqual(20);
      expect(retries[0]!.delayMs).toBeLessThanOrEqual(200);
      // Two runs of the first chunk (then the completion chunk), each in its own transaction.
      expect(runs.length).toBe(3);
      expect(runs[1]!.xactStart.getTime()).toBeGreaterThan(runs[0]!.xactStart.getTime());
      expect(msgs(lines)).toContain('job completed');
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 3, attempts: 0, last_error: null });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('40001 twice: two in-process retries, then success; attempts unchanged', async () => {
      const { jobId } = await jobWithDeals(fx, request, 4);
      let fences = 0;
      const lines = await failOpportunityUpdates('ser_twice', '40001', 2, () =>
        runSlice(fx.db.url, 'ser-2', {}, { beforeFence: () => void fences++ }),
      );

      expect(named(lines, 'chunk rolled back; retrying it in process').map((l) => [l.code, l.retry])).toEqual([
        ['40001', 1],
        ['40001', 2],
      ]);
      expect(fences).toBe(4); // three runs of chunk 1, then the completion chunk
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 4, attempts: 0, last_error: null });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('40001 three times: the in-process retries are exhausted and the job gets a job-level retry', async () => {
      const { jobId } = await jobWithDeals(fx, request, 4);
      const before = await effects(jobId);
      let fences = 0;
      const lines = await failOpportunityUpdates('ser_thrice', '40001', 3, async () => {
        const first = await runSlice(fx.db.url, 'ser-3', {}, { beforeFence: () => void fences++ });
        expect(fences).toBe(3); // the first run and exactly 2 retries
        expect(await effects(jobId)).toEqual(before); // nothing from any of the three runs
        const queued = await jobRow(jobId);
        expect(queued).toMatchObject({
          status: 'queued',
          attempts: 1,
          lease_token: null,
          lease_owner: null,
          lease_expires_at: null,
          last_error: { code: '40001', category: 'transaction_conflict', chunk_size: 500 },
        });
        const skipped = await makeDue(fx.sql, jobId);
        expect(skipped).toBeGreaterThan(0); // backoff for attempt 1: (0, 1s], at least 250 ms
        expect(skipped).toBeLessThanOrEqual(1_000);
        // The trigger has fired 3 times; the next slice succeeds.
        return [...first, ...(await runSlice(fx.db.url, 'ser-3b'))];
      });

      expect(named(lines, 'chunk rolled back; retrying it in process')).toHaveLength(2);
      expect(named(lines, 'job retry scheduled')).toEqual([expect.objectContaining({ attempts: 1, code: '40001' })]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 4, attempts: 1 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('a lost lease ends the retries at once: the retry’s fence matches 0 rows and nothing is written', async () => {
      const { jobId } = await jobWithDeals(fx, request, 4);
      let fences = 0;
      let leaseB: ClaimedJob | undefined;
      const lines = await failOpportunityUpdates('ser_lost', '40001', 1, () =>
        runSlice(fx.db.url, 'ser-A', {}, {
          beforeFence: async () => {
            fences += 1;
            if (fences !== 2) return;
            // Between the failed run and its retry, A's lease expires and B takes the job.
            await fx.sql.query("UPDATE bulk_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [jobId]);
            leaseB = await claim(poolFor('ser-B'), 'ser-B', jobId);
          },
        }),
      );

      expect(fences).toBe(2);
      expect(msgs(lines)).toContain('lease lost; stopped without writing');
      expect(msgs(lines)).not.toContain('job retry scheduled');
      expect(await jobRow(jobId)).toMatchObject({
        status: 'running',
        lease_token: leaseB!.leaseToken,
        lease_owner: 'ser-B',
        attempts: 1, // B's reclaim, nothing from A
        last_error: null,
        moved_count: 0,
      });
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('job-level retry and MAX_ATTEMPTS', () => {
    it('a poison chunk is retried with growing backoff until attempts exceed MAX_ATTEMPTS, then the job fails', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 6);
      const poison = deals[4]!; // in the second chunk of 3
      const skippedDelays: number[] = [];
      const slices = await withTrigger(
        'poison_deal',
        {
          body: `BEGIN
                   IF NEW.id = ${poison} AND NEW.stage_id <> OLD.stage_id THEN
                     RAISE EXCEPTION 'poison deal' USING ERRCODE = 'P0001';
                   END IF;
                   RETURN NEW;
                 END`,
          on: 'BEFORE UPDATE ON opportunities FOR EACH ROW',
        },
        async () => {
          const all: LoggedLine[][] = [];
          for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            all.push(await runSlice(fx.db.url, `poison-${attempt}`, { chunkSize: 3 }));
            const row = await jobRow(jobId);
            expect(row).toMatchObject({
              status: 'queued',
              attempts: attempt,
              lease_token: null,
              lease_owner: null,
              lease_expires_at: null,
              finished_at: null,
              last_error: { code: 'P0001', category: 'unknown', chunk_size: 3, message: 'poison deal' },
            });
            const skipped = await makeDue(fx.sql, jobId);
            expect(skipped).toBeGreaterThan(0);
            expect(skipped).toBeLessThanOrEqual(1_000 * 2 ** (attempt - 1));
            skippedDelays.push(skipped);
          }
          // The 9th run (claimed with attempts = 8) fails again: attempts would be 9 > MAX_ATTEMPTS.
          all.push(await runSlice(fx.db.url, 'poison-last', { chunkSize: 3 }));
          return all;
        },
      );

      expect(slices[0]!.filter((l) => l.msg === 'chunk committed').map((l) => l.moved)).toEqual([3]);
      for (const lines of slices) {
        expect(msgs(lines)).not.toContain('chunk rolled back; retrying it in process'); // P0001 is not 40P01/40001
        expect(msgs(lines)).not.toContain('chunk rolled back on a row error; re-running it in row mode');
      }
      expect(msgs(slices.at(-1)!)).toContain('job failed: retries exhausted');

      const failed = await jobRow(jobId);
      expect(failed).toMatchObject({
        status: 'failed',
        attempts: MAX_ATTEMPTS + 1,
        lease_token: null,
        lease_owner: null,
        lease_expires_at: null,
        moved_count: 3,
        skipped_count: 0,
        failed_count: 0,
        cursor_seq: 3,
        last_error: { code: 'P0001', message: 'poison deal' },
      });
      expect(failed.finished_at).toBeInstanceOf(Date);
      // The committed chunk stays committed; the rest stays pending.
      expect(await itemOutcomes(jobId)).toEqual({ moved: 3, pending: 3 });
      expect(await bulkTransitionsFor(jobId)).toEqual(deals.slice(0, 3));
      expect(await deal(poison)).toMatchObject({ version: 1 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
      // A poison job stops consuming workers.
      expect(await claimJob(poolFor('after-poison'), 'after-poison', SETTINGS.leaseTtlMs)).toBeNull();
      expect(skippedDelays).toHaveLength(MAX_ATTEMPTS);
    });

    it('a job reclaimed with attempts > MAX_ATTEMPTS fails at claim without running a chunk', async () => {
      const { jobId } = await jobWithDeals(fx, request, 4);
      await claim(poolFor('dead-owner'), 'dead-owner', jobId);
      // Its 9th run died: the lease expires with attempts = 8, and the reclaim makes it 9.
      await fx.sql.query(
        `UPDATE bulk_jobs SET attempts = $2, lease_expires_at = now() - interval '1 second',
                              last_error = '{"code":"57P01","message":"terminating connection"}' WHERE id = $1`,
        [jobId, MAX_ATTEMPTS],
      );
      let fences = 0;
      const lines = await runSlice(fx.db.url, 'reclaimer', {}, { beforeFence: () => void fences++ });

      expect(fences).toBe(0);
      expect(named(lines, 'job claimed')).toEqual([expect.objectContaining({ attempt: MAX_ATTEMPTS + 1 })]);
      expect(msgs(lines)).toContain('job failed: retries exhausted');
      expect(await jobRow(jobId)).toMatchObject({
        status: 'failed',
        attempts: MAX_ATTEMPTS + 1,
        lease_token: null,
        moved_count: 0,
        last_error: {
          category: 'attempts_exhausted',
          message: `attempts ${MAX_ATTEMPTS + 1} exceed MAX_ATTEMPTS (${MAX_ATTEMPTS})`,
          previous: { code: '57P01', message: 'terminating connection' },
        },
      });
      expect(await itemOutcomes(jobId)).toEqual({ pending: 4 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('permanent row errors: row mode with a savepoint per item', () => {
    /** A test-only trigger that raises check_violation when the marked deal is moved. */
    function checkViolationFor<T>(dealId: number, run: () => Promise<T>): Promise<T> {
      return withTrigger(
        'reject_marked_deal',
        {
          body: `BEGIN
                   IF NEW.id = ${dealId} AND NEW.stage_id <> OLD.stage_id THEN
                     RAISE EXCEPTION 'marked deal cannot move' USING ERRCODE = 'check_violation';
                   END IF;
                   RETURN NEW;
                 END`,
          on: 'BEFORE UPDATE ON opportunities FOR EACH ROW',
        },
        run,
      );
    }

    it('the set-based chunk rolls back; row mode fails only the marked item (reason = SQLSTATE), the rest proceeds', async () => {
      const { jobId, source, deals } = await jobWithDeals(fx, request, 6);
      const [d1, d2, marked, edited, deleted, d6] = deals as [number, number, number, number, number, number];
      // Ordinary concurrent outcomes in the same chunk: one manual move, one delete.
      expect((await request('POST', `/opportunities/${edited}/move`, { workspace: fx.ws.a, body: { to_stage_id: fx.stage.a3 } })).status).toBe(200);
      await fx.sql.query('DELETE FROM opportunities WHERE id = $1', [deleted]);
      const pool = poolFor('row-direct');
      const lease = await claim(pool, 'row-direct', jobId);

      await checkViolationFor(marked, async () => {
        const before = await effects(jobId);
        // 1. The set-based chunk: the marked row's class 23 error, attributed to step (c), aborts it all.
        const failure = await processNextChunk(pool, lease, SETTINGS).catch((err: unknown) => err);
        expect(failure).toBeInstanceOf(RowConstraintError);
        expect(failure).toMatchObject({ code: '23514', step: 'cas' });
        expect(await effects(jobId)).toEqual(before);

        // 2. Row mode, in a new transaction with a fresh fence.
        expect(await processNextChunk(pool, lease, { ...SETTINGS, mode: 'row' })).toEqual({
          kind: 'progressed',
          outcome: { moved: 3, skipped: 2, failed: 1, firstSeq: 1, lastSeq: 6 },
        });
      });

      expect(await itemOutcomes(jobId)).toEqual({
        moved: 3,
        'failed:23514': 1,
        'skipped:modified_since_snapshot': 1,
        'skipped:not_found': 1,
      });
      // The failed item's savepoint was rolled back: no move, no version bump, no transition.
      expect(await deal(marked)).toEqual({ stage: source, version: 1 });
      expect(await bulkTransitionsFor(jobId)).toEqual([d1, d2, d6]);
      for (const id of [d1, d2, d6]) expect(await deal(id)).toEqual({ stage: fx.stage.a2, version: 2 });
      expect(await deal(edited)).toEqual({ stage: fx.stage.a3, version: 2 });
      expect(await jobRow(jobId)).toMatchObject({ moved_count: 3, skipped_count: 2, failed_count: 1, cursor_seq: 6 });

      expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'completed' });
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 3, skipped_count: 2, failed_count: 1 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('the worker switches to row mode by itself and completes the job; no attempt is counted', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 7);
      const marked = deals[5]!;
      const lines = await checkViolationFor(marked, () => runSlice(fx.db.url, 'row-worker', { chunkSize: 4 }));

      expect(named(lines, 'chunk rolled back on a row error; re-running it in row mode')).toEqual([
        expect.objectContaining({ code: '23514', category: 'row_constraint', action: 'row_mode' }),
      ]);
      // Chunk 1 (no bad row) in set mode; chunk 2 in row mode; row mode lasts for that chunk only.
      expect(named(lines, 'chunk committed').map((l) => [l.mode, l.moved, l.failed])).toEqual([
        ['set', 4, 0],
        ['row', 2, 1],
      ]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 6, failed_count: 1, attempts: 0, last_error: null });
      expect(await bulkTransitionsFor(jobId)).toEqual(deals.filter((d) => d !== marked));
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('row mode absorbs only row errors: a lock timeout inside it rolls back the whole chunk, savepoints included', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 3);
      const pool = poolFor('row-lock');
      const lease = await claim(pool, 'row-lock', jobId);
      const user = await session();
      await user.client.query('BEGIN');
      await user.client.query('SELECT 1 FROM opportunities WHERE id = $1 FOR UPDATE', [deals[1]]);
      const before = await effects(jobId);

      // Item 1 moves and releases its savepoint; item 2 waits 2s for the row and times out.
      await expect(processNextChunk(pool, lease, { ...SETTINGS, mode: 'row' })).rejects.toMatchObject({ code: '55P03' });
      await user.client.query('ROLLBACK');
      expect(await effects(jobId)).toEqual(before); // item 1's released savepoint rolled back with the chunk
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('job-fatal: the destination stage fails its FK', () => {
    it('fails the job at once; committed chunks stay, the rest stays pending, no retry', async () => {
      const ws = fx.ws.a;
      const { rows } = await fx.sql.query<{ id: number }>(
        "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'Doomed', 900) RETURNING id::int AS id",
        [ws],
      );
      const doomed = rows[0]!.id;
      const { jobId, deals } = await jobWithDeals(fx, request, 6, doomed);
      let fences = 0;
      const admin = await session();

      const lines = await runSlice(fx.db.url, 'fatal', { chunkSize: 3 }, {
        beforeFence: async () => {
          fences += 1;
          if (fences !== 2) return;
          // After chunk 1 committed, the destination disappears. The schema forbids that (the job and
          // moved deals reference it), so the test bypasses FK enforcement for this one statement;
          // the worker's own session still enforces every FK.
          await admin.client.query('SET session_replication_role = replica');
          await admin.client.query('DELETE FROM stages WHERE id = $1', [doomed]);
          await admin.client.query('SET session_replication_role = DEFAULT');
        },
      });

      try {
        expect(fences).toBe(2); // no in-process retry, no row mode
        expect(msgs(lines)).toContain('job failed: destination stage is invalid');
        expect(msgs(lines)).not.toContain('chunk rolled back on a row error; re-running it in row mode');
        const failed = await jobRow(jobId);
        expect(failed).toMatchObject({
          status: 'failed',
          attempts: 0,
          lease_token: null,
          lease_owner: null,
          lease_expires_at: null,
          moved_count: 3,
          cursor_seq: 3,
          last_error: {
            code: '23503',
            constraint: 'opportunities_workspace_id_stage_id_fkey',
            category: 'invalid_destination',
          },
        });
        expect(failed.finished_at).toBeInstanceOf(Date);
        expect(await itemOutcomes(jobId)).toEqual({ moved: 3, pending: 3 });
        expect(await bulkTransitionsFor(jobId)).toEqual(deals.slice(0, 3));
        expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
        expect(await claimJob(poolFor('after-fatal'), 'after-fatal', SETTINGS.leaseTtlMs)).toBeNull();
      } finally {
        // Restore the stage so the shared fixture's references are valid again.
        await fx.sql.query(
          `INSERT INTO stages (id, workspace_id, name, position) OVERRIDING SYSTEM VALUE VALUES ($1, $2, 'Doomed', 900)
           ON CONFLICT DO NOTHING`,
          [doomed, ws],
        );
      }
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('lock and statement timeouts: job-level retry with a durable, smaller next slice', () => {
    it('55P03: each new worker runs half the size that timed out, down to 50; then the job completes at 50', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 300);
      const user = await session();
      await user.client.query('BEGIN');
      await user.client.query('SELECT 1 FROM opportunities WHERE id = $1 FOR UPDATE', [deals[0]]); // in every first chunk
      const before = await effects(jobId);
      const fetched: number[] = [];
      const hooks: ChunkHooks = { afterFetch: ({ items }) => void fetched.push(items) };

      // Four slices, each by a brand-new worker (own pool, nothing in memory): 200, 100, 50, 50.
      for (const [slice, size, next] of [
        [1, 200, 100],
        [2, 100, 50],
        [3, 50, 50],
        [4, 50, 50],
      ] as const) {
        const lines = await runSlice(fx.db.url, `timeout-${slice}`, { chunkSize: 200 }, hooks);
        expect(named(lines, 'job claimed')).toEqual([expect.objectContaining({ chunkSize: size, attempt: slice - 1 })]);
        expect(fetched.at(-1)).toBe(size);
        expect(named(lines, 'job retry scheduled')).toEqual([
          expect.objectContaining({ code: '55P03', attempts: slice, nextChunkSize: next }),
        ]);
        expect(await jobRow(jobId)).toMatchObject({
          status: 'queued',
          attempts: slice,
          last_error: { code: '55P03', category: 'contention', chunk_size: size },
        });
        expect(await effects(jobId)).toEqual(before); // every timed-out chunk rolled back entirely
        await makeDue(fx.sql, jobId);
      }

      await user.client.query('ROLLBACK');
      const lines = await runSlice(fx.db.url, 'timeout-5', { chunkSize: 200 }, hooks);
      expect(named(lines, 'job claimed')).toEqual([expect.objectContaining({ chunkSize: 50, attempt: 4 })]);
      expect(named(lines, 'chunk committed').map((l) => l.moved)).toEqual([50, 50, 50, 50, 50, 50]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 300, attempts: 4 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    }, 40_000);

    it('57014: a statement timeout also rolls back and halves the next slice', async () => {
      const { jobId } = await jobWithDeals(fx, request, 300);
      const before = await effects(jobId);
      await withTrigger(
        'stuck_transitions',
        { body: 'BEGIN PERFORM pg_sleep(15); RETURN NULL; END', on: 'BEFORE INSERT ON stage_transitions FOR EACH STATEMENT' },
        async () => {
          const lines = await runSlice(fx.db.url, 'stuck-1', { chunkSize: 200 });
          expect(named(lines, 'job retry scheduled')).toEqual([
            expect.objectContaining({ code: '57014', attempts: 1, nextChunkSize: 100 }),
          ]);
        },
      );
      expect(await effects(jobId)).toEqual(before);
      expect(await jobRow(jobId)).toMatchObject({ status: 'queued', last_error: { code: '57014', chunk_size: 200 } });

      await makeDue(fx.sql, jobId);
      const lines = await runSlice(fx.db.url, 'stuck-2', { chunkSize: 200 });
      expect(named(lines, 'chunk committed').map((l) => l.moved)).toEqual([100, 100, 100]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 300, attempts: 1 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    }, 40_000);
  });
});
