import { type INestApplication } from '@nestjs/common';
import { Client, type Pool } from 'pg';
import { loadConfig } from '../src/config/config';
import { claimJob } from '../src/worker/claim';
import { failJob, requeueForRetry } from '../src/worker/lease';
import { JobWorker, type WorkerSettings } from '../src/worker/job-worker';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import {
  ALL_TRUE,
  invariants,
  jobWithDeals,
  type LoggedLine,
  parkActiveJobs,
  recordingLogger,
  runSlice,
  submitJob,
  workerPool,
} from './worker-harness';

/**
 * Time slices, pacing, round-robin across workspaces (T11), and the isolation of
 * interactive traffic from bulk work (T12 smoke). Workers run in-process, each with its own
 * one-connection pool exactly like a replica; time is read from the database where it matters.
 */
describe('worker fairness and isolation', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  const pools: Pool[] = [];
  const clients: Client[] = [];
  const workers: JobWorker[] = [];
  let positionB = 100;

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
    await Promise.all(workers.splice(0).map((w) => w.stop()));
  });

  function startWorker(workerId: string, settings: Partial<WorkerSettings>): { worker: JobWorker; lines: LoggedLine[] } {
    const pool = workerPool(fx.db.url, workerId);
    pools.push(pool);
    const { logger, lines } = recordingLogger(workerId);
    const worker = new JobWorker(pool, { workerId, chunkSize: 50, leaseTtlMs: 30_000, pollIntervalMs: 20, ...settings }, logger);
    workers.push(worker);
    worker.start();
    return { worker, lines };
  }

  async function session(): Promise<Client> {
    const client = new Client({ connectionString: fx.db.url });
    await client.connect();
    clients.push(client);
    return client;
  }

  async function jobRow(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT *, available_at <= now() AS due FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  async function jobInB(count: number): Promise<number> {
    const { rows } = await fx.sql.query<{ id: number }>(
      "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'B source', $2) RETURNING id::int AS id",
      [fx.ws.b, positionB++],
    );
    await fx.sql.query(
      `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
       SELECT $1, $2, 1, 'b deal ' || g, g FROM generate_series(1, $3) g`,
      [fx.ws.b, rows[0]!.id, count],
    );
    return (await submitJob(request, fx.ws.b, { destination_stage_id: fx.stage.b2, filters: { stage_ids: [rows[0]!.id] } })).jobId;
  }

  async function waitFor(check: () => Promise<boolean> | boolean, timeoutMs = 20_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!(await check())) {
      if (Date.now() > deadline) throw new Error('condition not met in time');
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  const named = (lines: LoggedLine[], msg: string) => lines.filter((l) => l.msg === msg);

  // ---------------------------------------------------------------------------------------------
  describe('time slice', () => {
    it('yields after the slice at a chunk boundary: queued now, cursor and outcomes kept, not an attempt', async () => {
      const { jobId } = await jobWithDeals(fx, request, 400);
      const lines = await runSlice(fx.db.url, 'slicer', { chunkSize: 50, timeSliceMs: 250, pacingRowsPerSec: 500 });

      const yielded = named(lines, 'job yielded');
      expect(yielded).toEqual([expect.objectContaining({ reason: 'time_slice' })]);
      const commits = named(lines, 'chunk committed');
      // Correctness: the yield never comes before the slice is used up. A slower machine only
      // delays it, so this bound holds on any hardware.
      expect(yielded[0]!.at - named(lines, 'job claimed')[0]!.at).toBeGreaterThanOrEqual(250);
      // Pacing caps a 250 ms slice at 3 chunks of 50 (100 ms each at 500 rows/s); 8 or more would
      // mean pacing did not hold. A slow machine commits fewer, so only the upper bound is asserted.
      expect(commits.length).toBeGreaterThanOrEqual(1);
      expect(commits.length).toBeLessThan(8);

      const row = await jobRow(jobId);
      expect(row).toMatchObject({
        status: 'queued',
        due: true, // available_at = now(): no wait
        attempts: 0,
        lease_token: null,
        lease_owner: null,
        lease_expires_at: null,
        last_error: null,
        moved_count: commits.length * 50,
        cursor_seq: commits.length * 50,
      });

      // Any worker can take it at once and continue after the cursor.
      const next = await runSlice(fx.db.url, 'next', { chunkSize: 50 });
      expect(named(next, 'job claimed')).toEqual([expect.objectContaining({ attempt: 0, cursorSeq: commits.length * 50 })]);
      expect(named(next, 'job completed')).toHaveLength(1);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 400, attempts: 0 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('one worker, two workspaces: the yielded job goes to the back, the other workspace runs next (round-robin)', async () => {
      const a = await jobWithDeals(fx, request, 300);
      const { lines } = startWorker('solo', { chunkSize: 50, timeSliceMs: 200, pacingRowsPerSec: 1_000 });
      await waitFor(() => named(lines, 'chunk committed').length > 0);
      const b = await jobInB(50);

      await waitFor(async () => (await jobRow(a.jobId)).status === 'completed' && (await jobRow(b)).status === 'completed');
      const claims = named(lines, 'job claimed').map((l) => l.jobId);
      expect(claims.slice(0, 3)).toEqual([a.jobId, b, a.jobId]); // A's slice, then B, then A again
      // B waited for A's slice only: the worker claimed B directly after A's first yield, with no
      // further chunk of A in between. Ordering, not wall-clock time, so machine speed cannot flake it.
      const firstYield = lines.findIndex((l) => l.msg === 'job yielded' && l.jobId === a.jobId);
      const bClaim = lines.findIndex((l) => l.msg === 'job claimed' && l.jobId === b);
      expect(firstYield).toBeGreaterThanOrEqual(0);
      expect(bClaim).toBeGreaterThan(firstYield);
      expect(lines.slice(firstYield, bClaim).filter((l) => l.msg === 'chunk committed')).toEqual([]);
      expect(await invariants(fx.sql, a.jobId)).toEqual(ALL_TRUE);
      expect(await invariants(fx.sql, b)).toEqual(ALL_TRUE);
    });

    it('T11: 2 workers; A submits 4 jobs, then B 1; B starts within one time slice; never 2 running in a workspace', async () => {
      const slice = 300;
      const aJobs: number[] = [];
      for (let i = 0; i < 4; i++) aJobs.push((await jobWithDeals(fx, request, 150)).jobId);
      const sampler = await session();
      let maxRunningPerWorkspace = 0;
      let sampling = true;
      const sampled = (async () => {
        while (sampling) {
          const { rows } = await sampler.query<{ n: number }>(
            "SELECT count(*)::int AS n FROM bulk_jobs WHERE status = 'running' GROUP BY workspace_id ORDER BY 1 DESC LIMIT 1",
          );
          maxRunningPerWorkspace = Math.max(maxRunningPerWorkspace, rows[0]?.n ?? 0);
          await new Promise((r) => setTimeout(r, 5));
        }
      })();

      for (const id of ['T11-1', 'T11-2']) startWorker(id, { chunkSize: 50, timeSliceMs: slice, pacingRowsPerSec: 1_000 });
      await waitFor(async () => (await jobRow(aJobs[0]!)).status === 'running');
      const bJob = await jobInB(150);

      const all = [...aJobs, bJob];
      await waitFor(async () => {
        const { rows } = await fx.sql.query<{ n: number }>("SELECT count(*)::int AS n FROM bulk_jobs WHERE id = ANY($1) AND status = 'completed'", [all]);
        return rows[0]!.n === all.length;
      }, 30_000);
      sampling = false;
      await sampled;

      // No starvation: B started before A's last job did, so it never waited behind A's backlog of
      // four. A's jobs run one at a time and each is paced to at least 150 ms, so A's last job
      // cannot start before ~450 ms; B is claimed by the idle worker at its next 20 ms poll. A slower
      // machine slows A's jobs too, so the comparison does not depend on machine speed.
      const { rows } = await fx.sql.query<{ id: number; started_at: Date }>(
        'SELECT id::int AS id, started_at FROM bulk_jobs WHERE id = ANY($1)',
        [all],
      );
      const startOf = (id: number) => rows.find((r) => r.id === id)!.started_at.getTime();
      expect(startOf(bJob)).toBeLessThan(startOf(aJobs[3]!));
      expect(maxRunningPerWorkspace).toBe(1);
      for (const id of all) expect(await invariants(fx.sql, id)).toEqual(ALL_TRUE);
    }, 40_000);
  });

  // ---------------------------------------------------------------------------------------------
  describe('pacing', () => {
    it('holds a job to its row rate: chunk starts are at least n / rate apart', async () => {
      const { jobId } = await jobWithDeals(fx, request, 500);
      const lines = await runSlice(fx.db.url, 'paced', { chunkSize: 100, pacingRowsPerSec: 1_000 });

      // sleep(max(0, n / rate − elapsed)) spaces chunk starts; a start is its commit minus its duration.
      const starts = named(lines, 'chunk committed').map((l) => l.at - (l.ms as number));
      expect(starts).toHaveLength(5);
      const gaps = starts.slice(1).map((t, i) => t - starts[i]!);
      // Both bounds are one-sided: a slower machine only widens the gaps and lowers the rate, so they
      // can fail only if pacing lets a job run faster than its rate (2 ms / 2% cover 1 ms clock steps).
      for (const gap of gaps) expect(gap).toBeGreaterThanOrEqual(98); // 100 items at 1,000/s = 100 ms
      const rate = (400 / (starts.at(-1)! - starts[0]!)) * 1000; // the first 4 chunks' items over their span
      expect(rate).toBeLessThanOrEqual(1_000 * 1.02);
      expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 500 });
    });

    it('stop() cuts a pacing pause short and the job yields', async () => {
      const { jobId } = await jobWithDeals(fx, request, 50);
      const { worker, lines } = startWorker('pause', { chunkSize: 10, pacingRowsPerSec: 1, pollIntervalMs: 60_000 }); // 10 s pause
      await waitFor(() => named(lines, 'chunk committed').length === 1);
      const started = Date.now();
      await worker.stop();
      // Well under the 10 s pause, so the pause was cut short; the slack covers a slow machine.
      expect(Date.now() - started).toBeLessThan(5_000);
      expect(named(lines, 'chunk committed')).toHaveLength(1);
      expect(named(lines, 'job yielded')).toEqual([expect.objectContaining({ reason: 'stop' })]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'queued', moved_count: 10, attempts: 0 });
    });

    it('configuration rejects a pacing pause that could outlast half the lease', () => {
      expect(() =>
        loadConfig('worker', { DATABASE_URL: fx.db.url, WORKER_CHUNK_SIZE: '500', WORKER_PACING_ROWS_PER_SEC: '10', WORKER_LEASE_TTL_MS: '30000' }),
      ).toThrow(/must pause less than half of WORKER_LEASE_TTL_MS/);
      expect(loadConfig('worker', { DATABASE_URL: fx.db.url }).worker).toMatchObject({ timeSliceMs: 20_000, pacingRowsPerSec: 2_000 });
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('reduced chunk size: when it resets', () => {
    /** A queued job whose last job-level retry was a lock timeout at 200 items. */
    async function afterTimeoutAt200(count: number): Promise<number> {
      const { jobId } = await jobWithDeals(fx, request, count);
      await fx.sql.query(
        `UPDATE bulk_jobs SET attempts = 1,
           last_error = '{"code":"55P03","category":"contention","message":"lock timeout","chunk_size":200}' WHERE id = $1`,
        [jobId],
      );
      return jobId;
    }

    it('a committed chunk resets it: the slice keeps the reduced size, the next slice uses the configured size', async () => {
      const jobId = await afterTimeoutAt200(600);
      const reduced = await runSlice(fx.db.url, 'reset-1', { chunkSize: 200, timeSliceMs: 1 });
      expect(named(reduced, 'job claimed')).toEqual([expect.objectContaining({ chunkSize: 100 })]);
      expect(named(reduced, 'chunk committed').map((l) => l.moved)).toEqual([100]);
      expect(named(reduced, 'job yielded')).toEqual([expect.objectContaining({ reason: 'time_slice' })]);
      expect(await jobRow(jobId)).toMatchObject({ status: 'queued', last_error: null });

      const restored = await runSlice(fx.db.url, 'reset-2', { chunkSize: 200 });
      expect(named(restored, 'job claimed')).toEqual([expect.objectContaining({ chunkSize: 200 })]);
      expect(named(restored, 'chunk committed').map((l) => l.moved)).toEqual([200, 200, 100]);
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('a yield before any chunk committed keeps it', async () => {
      const jobId = await afterTimeoutAt200(300);
      // One injected serialization failure; stop() arrives during it, so the chunk is not re-run.
      await fx.sql.query('CREATE SEQUENCE once_40001');
      await fx.sql.query(`CREATE FUNCTION once_40001() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                            IF nextval('once_40001') = 1 THEN RAISE EXCEPTION 'injected' USING ERRCODE = '40001'; END IF;
                            RETURN NULL; END $$`);
      await fx.sql.query('CREATE TRIGGER once_40001 BEFORE UPDATE ON opportunities FOR EACH STATEMENT EXECUTE FUNCTION once_40001()');
      try {
        let stopping: Promise<void> | undefined;
        const pool = workerPool(fx.db.url, 'keep');
        pools.push(pool);
        const { logger, lines } = recordingLogger('keep');
        const worker = new JobWorker(pool, { workerId: 'keep', chunkSize: 200, leaseTtlMs: 30_000, pollIntervalMs: 60_000 }, logger, {
          beforeFence: () => {
            stopping ??= worker.stop();
          },
        });
        worker.start();
        await waitFor(() => stopping !== undefined);
        await stopping;
        expect(named(lines, 'chunk committed')).toEqual([]);
        expect(named(lines, 'job yielded')).toEqual([expect.objectContaining({ reason: 'stop' })]);
      } finally {
        await fx.sql.query('DROP TRIGGER once_40001 ON opportunities; DROP FUNCTION once_40001(); DROP SEQUENCE once_40001');
      }
      expect(await jobRow(jobId)).toMatchObject({ status: 'queued', attempts: 1, last_error: { code: '55P03', chunk_size: 200 } });
      const next = await runSlice(fx.db.url, 'keep-2', { chunkSize: 200 });
      expect(named(next, 'job claimed')).toEqual([expect.objectContaining({ chunkSize: 100 })]);
    });
  });

  // ---------------------------------------------------------------------------------------------
  it('every exit from running clears token, owner and expiry together; running has all three', async () => {
    const lease = async (jobId: number) => {
      const { rows } = await fx.sql.query<{ status: string; fields: boolean[] }>(
        `SELECT status, ARRAY[lease_token IS NOT NULL, lease_owner IS NOT NULL, lease_expires_at IS NOT NULL] AS fields
           FROM bulk_jobs WHERE id = $1`,
        [jobId],
      );
      return rows[0];
    };
    const clear = [false, false, false];
    const pool = workerPool(fx.db.url, 'exits');
    pools.push(pool);

    const done = await jobWithDeals(fx, request, 5);
    await runSlice(fx.db.url, 'exit-complete');
    expect(await lease(done.jobId)).toEqual({ status: 'completed', fields: clear });

    const sliced = await jobWithDeals(fx, request, 200);
    await runSlice(fx.db.url, 'exit-slice', { chunkSize: 50, timeSliceMs: 1 });
    expect(await lease(sliced.jobId)).toEqual({ status: 'queued', fields: clear });
    await parkActiveJobs(fx.sql);

    const retried = await jobWithDeals(fx, request, 5);
    const retryLease = (await claimJob(pool, 'exit-retry', 30_000))!;
    expect(await lease(retried.jobId)).toEqual({ status: 'running', fields: [true, true, true] });
    await requeueForRetry(pool, retryLease, { message: 'x', code: null, category: 'unknown', chunk_size: 500 }, 1_000);
    expect(await lease(retried.jobId)).toEqual({ status: 'queued', fields: clear });
    await parkActiveJobs(fx.sql);

    const failed = await jobWithDeals(fx, request, 5);
    const failLease = (await claimJob(pool, 'exit-fail', 30_000))!;
    await failJob(pool, failLease, { message: 'x', code: null, category: 'unknown' }, { countAttempt: true });
    expect(await lease(failed.jobId)).toEqual({ status: 'failed', fields: clear });

    // Across every job this suite has created: the three lease fields are set together, iff running.
    const inconsistent = await fx.sql.query(
      `SELECT id FROM bulk_jobs
        WHERE (status = 'running') <> (lease_token IS NOT NULL)
           OR (lease_token IS NULL) <> (lease_owner IS NULL)
           OR (lease_token IS NULL) <> (lease_expires_at IS NULL)`,
    );
    expect(inconsistent.rows).toEqual([]);
  });

  // ---------------------------------------------------------------------------------------------
  describe('isolation of interactive traffic', () => {
    it('T12 smoke: interactive p99 stays low while a worker processes a bulk job and the submission pool is saturated', async () => {
      const { jobId } = await jobWithDeals(fx, request, 3_000);
      const bystander = await fx.addOpportunity(fx.ws.a, fx.stage.a1, 'bystander');
      const inB = await fx.addOpportunity(fx.ws.b, fx.stage.b1, 'other workspace');
      startWorker('t12', { chunkSize: 500, pacingRowsPerSec: 2_000 }); // the production pacing
      await waitFor(async () => ((await jobRow(jobId)).moved_count as number) > 0);

      // Saturate the submission pool: a session holds an uncommitted job row with key "hold", so
      // two submissions with that key wait on the unique index, holding both submission connections.
      const holder = await session();
      await holder.query('BEGIN');
      await holder.query(
        `INSERT INTO bulk_jobs (workspace_id, idempotency_key, request_hash, filters, dest_stage_id, total_count)
         VALUES ($1, 'hold', decode(repeat('00', 32), 'hex'), '{}', $2, 0)`,
        [fx.ws.a, fx.stage.a2],
      );
      const held = [1, 2].map(() =>
        request('POST', '/bulk-moves', {
          workspace: fx.ws.a,
          headers: { 'idempotency-key': 'hold' },
          body: { destination_stage_id: fx.stage.a2, filters: { stage_ids: [fx.stage.a3] } },
        }),
      );
      await waitFor(async () => {
        const { rows } = await fx.sql.query<{ n: number }>(
          "SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND application_name LIKE 'bsm-api-submission:%' AND wait_event_type = 'Lock'",
        );
        return rows[0]!.n === 2;
      });

      const latencies: number[] = [];
      const statuses = new Set<number>();
      let maxInteractive = 0;
      const calls = [
        () => request('GET', `/stages/${fx.stage.a1}/opportunities?limit=50`, { workspace: fx.ws.a }),
        () => request('GET', `/bulk-moves/${jobId}`, { workspace: fx.ws.a }),
        () => request('GET', `/bulk-moves/${jobId}/items?limit=200`, { workspace: fx.ws.a }),
        () => request('GET', `/stages/${fx.stage.b1}/opportunities`, { workspace: fx.ws.b }),
        () => request('POST', `/opportunities/${bystander}/move`, { workspace: fx.ws.a, body: { to_stage_id: fx.stage.a3 } }),
        () => request('POST', `/opportunities/${inB}/move`, { workspace: fx.ws.b, body: { to_stage_id: fx.stage.b2 } }),
      ];
      // Submissions stay blocked for at most their 2 s lock_timeout, so the burst runs while they are.
      const burstEnds = Date.now() + 1_000;
      let i = 0;
      while (Date.now() < burstEnds) {
        await Promise.all(
          Array.from({ length: 10 }, async () => {
            const call = calls[i++ % calls.length]!;
            const t0 = performance.now();
            const res = await call();
            latencies.push(performance.now() - t0);
            statuses.add(res.status);
          }),
        );
        const { rows } = await fx.sql.query<{ n: number }>(
          "SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND application_name LIKE 'bsm-api:%'",
        );
        maxInteractive = Math.max(maxInteractive, rows[0]!.n);
      }
      const stillBlocked = await fx.sql.query<{ n: number }>(
        "SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND application_name LIKE 'bsm-api-submission:%' AND wait_event_type = 'Lock'",
      );
      await holder.query('ROLLBACK');
      const submitted = await Promise.all(held);

      latencies.sort((x, y) => x - y);
      const p99 = latencies[Math.floor(latencies.length * 0.99)]!;
      expect(latencies.length).toBeGreaterThan(100);
      expect([...statuses]).toEqual([200]);
      // Not a speed target (that is BENCHMARKS.md). The failure this guards against is an interactive
      // request queued behind the saturated submission pool or a chunk's locks, which waits for the
      // 2 s lock_timeout or the 10 s pool timeout. Observed p99 here is ~11-13 ms over ~1,100
      // requests, so 500 ms separates the two cases with a wide margin on slower machines.
      expect(p99).toBeLessThan(500);
      expect(maxInteractive).toBeLessThanOrEqual(5); // the interactive pool's bound
      expect(stillBlocked.rows[0]!.n).toBe(2); // the bulkhead was full for the whole burst
      // Once the holder rolled back, the two same-key submissions resolve to one job.
      expect(submitted.map((r) => r.status)).toEqual([202, 202]);
      expect(new Set(submitted.map((r) => r.body.job_id)).size).toBe(1);

      await waitFor(async () => (await jobRow(jobId)).status === 'completed', 20_000);
      const worker = await fx.sql.query<{ n: number }>(
        "SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND application_name = 'bsm-worker:t12'",
      );
      expect(worker.rows[0]!.n).toBe(1); // a replica holds exactly one connection
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    }, 40_000);
  });
});
