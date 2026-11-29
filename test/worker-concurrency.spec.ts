import { type INestApplication } from '@nestjs/common';
import { Client, type Pool } from 'pg';
import { JsonLogger } from '../src/common/logger';
import { withTransaction } from '../src/database/database';
import { claimJob, type ClaimedJob } from '../src/worker/claim';
import { applyChunk, type ChunkSettings, fetchPendingItems, processNextChunk } from '../src/worker/chunk';
import { JobWorker } from '../src/worker/job-worker';
import { classifyFailure } from '../src/worker/failures';
import { failJob, type LastError, requeueForRetry, yieldJob } from '../src/worker/lease';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { ALL_TRUE, gate, invariants, jobWithDeals, parkActiveJobs, workerPool } from './worker-harness';

const SETTINGS: ChunkSettings = { chunkSize: 500, leaseTtlMs: 30_000 };

/**
 * M5 (Section 19): ownership, atomicity and manual-edit precedence under real concurrency.
 * Every actor that must act independently has its own PostgreSQL connection; tests coordinate
 * through hooks (Section 13) and explicit signals, and read state from the database.
 */
describe('worker concurrency and fencing', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  const pools: Pool[] = [];
  const clients: Client[] = [];
  /** Worker loops a test started. Stopped after each test, so a failed assertion cannot leave one running. */
  const loops: JobWorker[] = [];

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
  afterEach(async () => {
    await Promise.all(loops.splice(0).map((w) => w.stop()));
  });

  function poolFor(worker: string): Pool {
    const pool = workerPool(fx.db.url, worker);
    pools.push(pool);
    return pool;
  }

  async function session(): Promise<Client> {
    const client = new Client({ connectionString: fx.db.url });
    await client.connect();
    clients.push(client);
    return client;
  }

  async function claim(pool: Pool, worker: string, jobId: number): Promise<ClaimedJob> {
    const claimed = await claimJob(pool, worker, SETTINGS.leaseTtlMs);
    expect(claimed?.jobId).toBe(jobId);
    return claimed!;
  }

  /** Everything a chunk could change, for before/after comparison. */
  async function snapshot(jobId: number) {
    const job = await fx.sql.query('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    const items = await fx.sql.query(
      'SELECT seq, status, reason, processed_at FROM bulk_job_items WHERE job_id = $1 ORDER BY seq',
      [jobId],
    );
    const opportunities = await fx.sql.query(
      `SELECT o.id, o.stage_id, o.version, o.name, o.updated_at FROM opportunities o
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

  async function deal(id: number): Promise<{ stage: number; version: number; name: string }> {
    const { rows } = await fx.sql.query<{ stage: number; version: number; name: string }>(
      'SELECT stage_id::int AS stage, version, name FROM opportunities WHERE id = $1',
      [id],
    );
    return rows[0]!;
  }

  async function runRemaining(pool: Pool, lease: ClaimedJob): Promise<void> {
    for (;;) {
      const result = await processNextChunk(pool, lease, SETTINGS);
      if (result.kind === 'completed') return;
      expect(result.kind).not.toBe('lease_lost');
    }
  }

  /** Waits until `pid` is blocked on a lock held by `blockerPid`: the real wait, observed in PostgreSQL. */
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

  // ---------------------------------------------------------------------------------------------
  describe('T3: a stale worker cannot write after another worker takes the job (I11)', () => {
    /** Starts worker A's loop and pauses it at beforeFence of its first chunk; B then takes over. */
    async function takeOver(onResume: () => void | Promise<void>) {
      const { jobId, deals } = await jobWithDeals(fx, request, 6);
      const paused = gate();
      const resume = gate();
      let firstChunk = true;
      const logs: string[] = [];
      const logger = new JsonLogger('worker', 'A', 'log');
      jest.spyOn(logger, 'info').mockImplementation((msg) => void logs.push(msg));
      jest.spyOn(logger, 'error').mockImplementation(() => undefined);

      const workerA = new JobWorker(
        poolFor('A'),
        { workerId: 'A', chunkSize: 500, leaseTtlMs: 30_000, pollIntervalMs: 50 },
        logger,
        {
          beforeFence: async () => {
            if (!firstChunk) return;
            firstChunk = false;
            paused.open();
            await resume.opened;
            await onResume();
          },
        },
      );
      loops.push(workerA);
      workerA.start();
      await paused.opened; // A holds token T1 and is outside any transaction
      const tokenA = (await jobRow(jobId)).lease_token as string;

      // A's lease expires (it was paused too long) and B claims the job: token T2.
      await fx.sql.query("UPDATE bulk_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [jobId]);
      const leaseB = await claim(poolFor('B'), 'B', jobId);
      expect(leaseB.leaseToken).not.toBe(tokenA);
      expect(leaseB.attempts).toBe(1);
      const afterTakeover = await snapshot(jobId);

      resume.open();
      return { jobId, deals, workerA, tokenA, leaseB, afterTakeover, logs };
    }

    async function waitForLog(logs: string[], msg: string): Promise<void> {
      const deadline = Date.now() + 5_000;
      while (!logs.includes(msg)) {
        if (Date.now() > deadline) throw new Error(`no "${msg}" log; saw ${JSON.stringify(logs)}`);
        await new Promise((r) => setTimeout(r, 10));
      }
    }

    it('A resumes into a fence that matches 0 rows and writes nothing', async () => {
      const t = await takeOver(() => undefined);
      await waitForLog(t.logs, 'lease lost; stopped without writing');
      await t.workerA.stop();

      // B's ownership and the whole job are exactly as B left them.
      expect(await snapshot(t.jobId)).toEqual(t.afterTakeover);
      expect(await jobRow(t.jobId)).toMatchObject({ status: 'running', lease_token: t.leaseB.leaseToken, lease_owner: 'B' });

      // B completes the job normally.
      await runRemaining(poolFor('B2'), t.leaseB);
      expect(await jobRow(t.jobId)).toMatchObject({ status: 'completed', moved_count: 6 });
      expect(await invariants(fx.sql, t.jobId)).toEqual(ALL_TRUE);
    });

    it('A’s failure path cannot requeue B’s job: its token-guarded retry-scheduling write matches 0 rows', async () => {
      // An injected transient error as A resumes sends A down its failure path, which schedules a
      // job-level retry with token T1.
      const t = await takeOver(() => Promise.reject(new Error('injected transient error')));
      await waitForLog(t.logs, 'lease lost; wrote nothing');
      await t.workerA.stop();

      expect(await snapshot(t.jobId)).toEqual(t.afterTakeover);
      expect(await jobRow(t.jobId)).toMatchObject({
        status: 'running',
        lease_token: t.leaseB.leaseToken,
        attempts: 1,
        last_error: null,
      });
    });

    it('every job-state write checks the token itself, not a fence from an earlier transaction', async () => {
      const t = await takeOver(() => undefined);
      await waitForLog(t.logs, 'lease lost; stopped without writing');
      await t.workerA.stop();
      const stale = { jobId: t.jobId, leaseToken: t.tokenA };
      const poolA = poolFor('A-direct');

      // Fence + renew.
      expect(await processNextChunk(poolA, stale, SETTINGS)).toEqual({ kind: 'lease_lost' });
      // Every write that ends a lease: job-level retry, terminal failure, yield.
      const error: LastError = { message: 'stale', code: null, category: 'unknown', chunk_size: 500 };
      expect(await requeueForRetry(poolA, stale, error, 1_000)).toBe(false);
      expect(await failJob(poolA, stale, error, { countAttempt: true })).toBe(false);
      expect(await yieldJob(poolA, stale)).toBe(false);
      // Progress + cursor: even with the fence bypassed, the token-guarded counter write fails, and
      // with it the whole transaction, CAS moves included.
      const fenced = { ...stale, workspaceId: fx.ws.a, destStageId: fx.stage.a2, cursorSeq: 0 };
      await expect(
        withTransaction(poolA, async (tx) => applyChunk(tx, fenced, await fetchPendingItems(tx, fenced, 500))),
      ).rejects.toThrow('progress write did not match the lease');

      expect(await snapshot(t.jobId)).toEqual(t.afterTakeover);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('T5: a crash during a chunk transaction leaves no trace (I8, I9)', () => {
    it('pg_terminate_backend at beforeCommit rolls back the whole chunk; a new owner completes the job', async () => {
      const { jobId } = await jobWithDeals(fx, request, 12);
      const workerPoolA = poolFor('T5-A');
      const lease = await claim(workerPoolA, 'T5-A', jobId);

      // A first chunk commits normally, so the job has committed progress worth protecting.
      expect(await processNextChunk(workerPoolA, lease, { ...SETTINGS, chunkSize: 5 })).toMatchObject({
        kind: 'progressed',
      });
      const before = await snapshot(jobId);
      let killedPid = 0;

      // The second chunk has done every write when it reaches beforeCommit; its backend is killed.
      await expect(
        processNextChunk(workerPoolA, lease, { ...SETTINGS, chunkSize: 5 }, {
          beforeCommit: async ({ backendPid }) => {
            killedPid = backendPid;
            const { rows } = await fx.sql.query<{ done: boolean }>('SELECT pg_terminate_backend($1, 5000) AS done', [
              backendPid,
            ]);
            expect(rows[0]?.done).toBe(true);
          },
        }),
      ).rejects.toThrow();

      // PostgreSQL rolled the open transaction back: moves, transitions, outcomes, counters,
      // cursor and the lease renewal are all exactly as before the chunk.
      const after = await snapshot(jobId);
      expect(after).toEqual(before);
      expect(after.job).toMatchObject({ moved_count: 5, cursor_seq: 5, status: 'running', lease_token: lease.leaseToken });
      const gone = await fx.sql.query('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [killedPid]);
      expect(gone.rowCount).toBe(0);
      expect((await workerPoolA.query('SELECT 1 AS ok')).rows).toEqual([{ ok: 1 }]); // broken client was discarded

      // Recovery as in M4: the lease expires, another worker claims and continues from pending items.
      await fx.sql.query("UPDATE bulk_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [jobId]);
      const workerPoolB = poolFor('T5-B');
      const leaseB = await claim(workerPoolB, 'T5-B', jobId);
      expect(leaseB).toMatchObject({ attempts: 1, cursorSeq: 5 });
      await runRemaining(workerPoolB, leaseB);

      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 12, skipped_count: 0 });
      expect((await bulkTransitionsFor(jobId)).length).toBe(12);
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('T7: manual edits win (I6, I7)', () => {
    /** Claims the job and runs its chunk paused at beforeFence; `whilePaused` runs during the pause. */
    async function runChunkAfter(jobId: number, whilePaused: () => Promise<void>): Promise<ClaimedJob> {
      const pool = poolFor(`T7-${jobId}`);
      const lease = await claim(pool, 'T7', jobId);
      const paused = gate();
      const resume = gate();
      const chunk = processNextChunk(pool, lease, SETTINGS, {
        beforeFence: async () => {
          paused.open();
          await resume.opened;
        },
      });
      await paused.opened; // the worker is between chunks, holding only its lease
      await whilePaused();
      resume.open();
      expect(await chunk).toMatchObject({ kind: 'progressed' });
      expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'completed' });
      return lease;
    }

    it('A: deals moved or edited after the snapshot keep the manual change and are skipped', async () => {
      const { jobId, source, deals } = await jobWithDeals(fx, request, 10);
      const [m1, m2, m3, renamed, ...untouched] = deals as [number, number, number, number, ...number[]];

      await runChunkAfter(jobId, async () => {
        for (const [id, to] of [[m1, fx.stage.a3], [m2, fx.stage.a1], [m3, fx.stage.a3]] as const) {
          const res = await request('POST', `/opportunities/${id}/move`, { workspace: fx.ws.a, body: { to_stage_id: to } });
          expect(res.status).toBe(200);
        }
        // Not a stage change: any write bumps version, so the snapshot no longer matches.
        await fx.sql.query("UPDATE opportunities SET name = 'Renamed by user', version = version + 1 WHERE id = $1", [
          renamed,
        ]);
      });

      expect(await deal(m1)).toEqual({ stage: fx.stage.a3, version: 2, name: 'deal 1' });
      expect(await deal(m2)).toEqual({ stage: fx.stage.a1, version: 2, name: 'deal 2' });
      expect(await deal(m3)).toEqual({ stage: fx.stage.a3, version: 2, name: 'deal 3' });
      expect(await deal(renamed)).toEqual({ stage: source, version: 2, name: 'Renamed by user' });
      expect(await itemOutcomes(jobId)).toEqual({ moved: 6, 'skipped:modified_since_snapshot': 4 });
      expect(await bulkTransitionsFor(jobId)).toEqual(untouched);
      for (const id of untouched) expect(await deal(id)).toMatchObject({ stage: fx.stage.a2, version: 2 });
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 6, skipped_count: 4 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('B: a deal deleted after the snapshot is skipped as not_found; the rest proceeds', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 5);
      await runChunkAfter(jobId, async () => {
        await fx.sql.query('DELETE FROM opportunities WHERE id = $1', [deals[2]]);
      });

      expect(await itemOutcomes(jobId)).toEqual({ moved: 4, 'skipped:not_found': 1 });
      expect(await bulkTransitionsFor(jobId)).not.toContain(deals[2]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 4, skipped_count: 1 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('C: a manual transaction holding a target row makes the CAS wait, re-check, and skip that deal', async () => {
      const { jobId, source, deals } = await jobWithDeals(fx, request, 5);
      const target = deals[1]!;
      const pool = poolFor('T7-C');
      const lease = await claim(pool, 'T7-C', jobId);

      // The manual move transaction (Section 8), stopped just before its COMMIT.
      const user = await session();
      const { rows: pidRows } = await user.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      const userPid = pidRows[0]?.pid ?? 0;
      await user.query('BEGIN');
      await user.query('SELECT stage_id, version FROM opportunities WHERE workspace_id = $1 AND id = $2 FOR UPDATE', [
        fx.ws.a,
        target,
      ]);
      await user.query(
        'UPDATE opportunities SET stage_id = $3, version = version + 1, updated_at = now() WHERE workspace_id = $1 AND id = $2',
        [fx.ws.a, target, fx.stage.a3],
      );
      await user.query(
        `INSERT INTO stage_transitions (workspace_id, opportunity_id, from_stage_id, to_stage_id, source)
         VALUES ($1, $2, $3, $4, 'manual')`,
        [fx.ws.a, target, source, fx.stage.a3],
      );

      const fetched = gate();
      let workerPid = 0;
      const chunk = processNextChunk(pool, lease, SETTINGS, {
        afterFetch: ({ backendPid }) => {
          workerPid = backendPid;
          fetched.open();
        },
      });
      await fetched.opened;
      await waitUntilBlocked(workerPid, userPid); // the CAS really waits on the user's row lock
      await user.query('COMMIT');

      // READ COMMITTED re-evaluated the CAS on the committed row: version 2 != 1, so it dropped out.
      expect(await chunk).toEqual({ kind: 'progressed', outcome: { moved: 4, skipped: 1, failed: 0, firstSeq: 1, lastSeq: 5 } });
      expect(await deal(target)).toEqual({ stage: fx.stage.a3, version: 2, name: 'deal 2' });
      expect(await itemOutcomes(jobId)).toEqual({ moved: 4, 'skipped:modified_since_snapshot': 1 });
      expect(await bulkTransitionsFor(jobId)).toEqual(deals.filter((d) => d !== target));
      expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'completed' });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('bounded lock waits on both write paths (Section 10)', () => {
    it('bulk path: a row held past lock_timeout (2s) fails the chunk with 55P03 and rolls all of it back', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 4);
      const pool = poolFor('LT-bulk');
      const lease = await claim(pool, 'LT-bulk', jobId);
      const user = await session();
      await user.query('BEGIN');
      await user.query('SELECT 1 FROM opportunities WHERE id = $1 FOR UPDATE', [deals[3]]);
      const before = await snapshot(jobId);

      let fetchedAt = 0;
      const failure = await processNextChunk(pool, lease, SETTINGS, {
        afterFetch: () => {
          fetchedAt = Date.now();
        },
      }).catch((err: unknown) => err);
      const waited = Date.now() - fetchedAt;
      await user.query('ROLLBACK');

      expect(failure).toMatchObject({ code: '55P03' });
      expect(waited).toBeGreaterThanOrEqual(1_900);
      expect(waited).toBeLessThan(5_000);
      // Deals 1-3 were updated by the CAS before it blocked on deal 4: all of it rolled back.
      expect(await snapshot(jobId)).toEqual(before);

      // A job-level retry with a smaller next slice (worker-recovery.spec.ts covers that path).
      expect(classifyFailure(failure).action).toBe('retry_job_smaller');
      expect(await jobRow(jobId)).toMatchObject({ status: 'running', lease_token: lease.leaseToken });
    });

    it('manual path: a move blocked by a chunk in flight gets 503 busy_retry after 2s and writes nothing', async () => {
      const { jobId, source, deals } = await jobWithDeals(fx, request, 3);
      const target = deals[0]!;
      const pool = poolFor('LT-manual');
      const lease = await claim(pool, 'LT-manual', jobId);
      const atCommit = gate();
      const finish = gate();
      // The chunk has moved every deal (rows locked) and pauses right before COMMIT.
      const chunk = processNextChunk(pool, lease, SETTINGS, {
        beforeCommit: async () => {
          atCommit.open();
          await finish.opened;
        },
      });
      await atCommit.opened;

      const started = Date.now();
      const blocked = await request('POST', `/opportunities/${target}/move`, {
        workspace: fx.ws.a,
        body: { to_stage_id: fx.stage.a3 },
      });
      expect(Date.now() - started).toBeGreaterThanOrEqual(1_900);
      expect(blocked.status).toBe(503);
      expect(blocked.body.error.code).toBe('busy_retry');
      const manual = await fx.sql.query("SELECT 1 FROM stage_transitions WHERE opportunity_id = $1 AND source = 'manual'", [
        target,
      ]);
      expect(manual.rowCount).toBe(0);

      finish.open();
      expect(await chunk).toMatchObject({ kind: 'progressed', outcome: { moved: 3 } });
      expect(await deal(target)).toMatchObject({ stage: fx.stage.a2, version: 2 });

      // Retried, the manual move applies on top of the bulk move: history is bulk, then manual.
      const retried = await request('POST', `/opportunities/${target}/move`, {
        workspace: fx.ws.a,
        body: { to_stage_id: fx.stage.a3 },
      });
      expect(retried.body.opportunity).toMatchObject({ stage_id: fx.stage.a3, version: 3 });
      const history = await fx.sql.query<{ source: string; from: number; to: number }>(
        `SELECT source, from_stage_id::int AS "from", to_stage_id::int AS "to"
           FROM stage_transitions WHERE opportunity_id = $1 ORDER BY id`,
        [target],
      );
      expect(history.rows).toEqual([
        { source: 'bulk', from: source, to: fx.stage.a2 },
        { source: 'manual', from: fx.stage.a2, to: fx.stage.a3 },
      ]);
    });

    it('bulk path: statement_timeout (10s) aborts a stuck chunk and rolls it back', async () => {
      const { jobId } = await jobWithDeals(fx, request, 2);
      const pool = poolFor('ST');
      const lease = await claim(pool, 'ST', jobId);
      const before = await snapshot(jobId);
      await fx.sql.query(`
        CREATE FUNCTION slow_transition() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_sleep(15); RETURN NEW; END $$;
        CREATE TRIGGER slow_transition BEFORE INSERT ON stage_transitions
          FOR EACH STATEMENT EXECUTE FUNCTION slow_transition();`);
      try {
        const started = Date.now();
        await expect(processNextChunk(pool, lease, SETTINGS)).rejects.toMatchObject({ code: '57014' });
        expect(Date.now() - started).toBeGreaterThanOrEqual(9_500);
      } finally {
        await fx.sql.query('DROP TRIGGER slow_transition ON stage_transitions; DROP FUNCTION slow_transition();');
      }
      expect(await snapshot(jobId)).toEqual(before);
    }, 30_000);

    it('applies the timeouts with SET LOCAL: the worker session is back to its defaults after a chunk', async () => {
      const { jobId } = await jobWithDeals(fx, request, 2);
      const pool = poolFor('LOCAL'); // one connection, so these SHOWs run on the chunk's session
      const lease = await claim(pool, 'LOCAL', jobId);
      await processNextChunk(pool, lease, SETTINGS);
      const lock = await pool.query<{ lock_timeout: string }>('SHOW lock_timeout');
      const statement = await pool.query<{ statement_timeout: string }>('SHOW statement_timeout');
      expect([lock.rows[0]?.lock_timeout, statement.rows[0]?.statement_timeout]).toEqual(['0', '0']);
    });
  });
});
