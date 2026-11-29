import { type INestApplication } from '@nestjs/common';
import { Client, type Pool } from 'pg';
import { JsonLogger } from '../src/common/logger';
import { JobWorker, type WorkerSettings } from '../src/worker/job-worker';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { ALL_TRUE, invariants, parkActiveJobs, submitJob, workerPool } from './worker-harness';

/** The job loop: claim, run chunks to completion, poll when idle, stop between chunks. */
describe('worker loop', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  const pools: Pool[] = [];
  let logLines: Record<string, unknown>[];
  let spy: jest.SpyInstance;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
  });
  afterAll(async () => {
    await Promise.all(pools.map((p) => p.end()));
    await app?.close();
    await fx?.close();
  });
  beforeEach(async () => {
    await parkActiveJobs(fx.sql);
    logLines = [];
    spy = jest.spyOn(process.stdout, 'write').mockImplementation((chunk) => {
      for (const line of String(chunk).split('\n').filter(Boolean)) {
        logLines.push(JSON.parse(line) as Record<string, unknown>);
      }
      return true;
    });
  });
  /** Every worker a test created; stopped after each test so a failed assertion cannot leave a loop running. */
  const workers: JobWorker[] = [];
  afterEach(async () => {
    await Promise.all(workers.splice(0).map((w) => w.stop()));
    spy.mockRestore();
  });

  function newWorker(id: string, overrides: Partial<WorkerSettings> = {}): JobWorker {
    const pool = workerPool(fx.db.url, id);
    pools.push(pool);
    const settings: WorkerSettings = { workerId: id, chunkSize: 500, leaseTtlMs: 30_000, pollIntervalMs: 50, ...overrides };
    const worker = new JobWorker(pool, settings, new JsonLogger('worker', id, 'log'));
    workers.push(worker);
    return worker;
  }

  async function dealsIn(workspace: number, stage: number, count: number): Promise<void> {
    await fx.sql.query(
      `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
       SELECT $1, $2, 1, 'deal ' || g, g FROM generate_series(1, $3) g`,
      [workspace, stage, count],
    );
  }

  async function job(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  async function waitFor(check: () => Promise<boolean>, timeoutMs = 10_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!(await check())) {
      if (Date.now() > deadline) throw new Error('condition not met in time');
      await new Promise((r) => setTimeout(r, 25));
    }
  }

  const errors = () => logLines.filter((l) => l.level === 'error' || l.level === 'fatal');

  it('picks up a submitted job by polling and runs it to completion, one log line per chunk', async () => {
    await dealsIn(fx.ws.a, fx.stage.a1, 25);
    const { jobId } = await submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a3, filters: {} });
    const worker = newWorker('loop-1', { chunkSize: 10 });

    worker.start();
    try {
      await waitFor(async () => (await job(jobId)).status === 'completed');
    } finally {
      await worker.stop();
    }

    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    expect((await job(jobId)).moved_count).toBe(25);
    const chunks = logLines.filter((l) => l.msg === 'chunk committed' && l.jobId === jobId);
    expect(chunks.map((l) => [l.firstSeq, l.lastSeq, l.moved])).toEqual([
      [1, 10, 10],
      [11, 20, 10],
      [21, 25, 5],
    ]);
    expect(logLines.filter((l) => l.msg === 'job completed' && l.jobId === jobId)).toHaveLength(1);
    expect(errors()).toEqual([]);
  });

  it('stays idle and healthy with nothing to do, and stops promptly', async () => {
    const worker = newWorker('idle');
    worker.start();
    await new Promise((r) => setTimeout(r, 400)); // several poll intervals
    const started = Date.now();
    await worker.stop();
    expect(Date.now() - started).toBeLessThan(500);
    expect(errors()).toEqual([]);
    expect(logLines.filter((l) => l.msg === 'job claimed')).toEqual([]);
  });

  it('stops promptly when stop() arrives while a claim is in flight (no poll-interval sleep after it)', async () => {
    const worker = newWorker('claiming', { pollIntervalMs: 60_000 });
    const locker = new Client({ connectionString: fx.db.url });
    await locker.connect();
    try {
      // Holds the claim query inside PostgreSQL, so stop() provably lands while it is in flight.
      await locker.query('BEGIN');
      await locker.query('LOCK TABLE bulk_jobs IN ACCESS EXCLUSIVE MODE');
      worker.start();
      await waitFor(async () => {
        const { rows } = await fx.sql.query(
          "SELECT 1 FROM pg_stat_activity WHERE application_name = 'bsm-worker:claiming' AND wait_event_type = 'Lock'",
        );
        return rows.length === 1;
      });
      const stopped = worker.stop();
      await locker.query('ROLLBACK');
      const started = Date.now();
      await stopped;
      expect(Date.now() - started).toBeLessThan(1_000);
    } finally {
      await locker.end();
    }
    expect(errors()).toEqual([]);
  });

  it('on stop, finishes the chunk in flight, starts no other, and yields the job', async () => {
    await dealsIn(fx.ws.a, fx.stage.a1, 300);
    const { jobId } = await submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a2, filters: {} });
    const worker = newWorker('stopper', { chunkSize: 10 });

    worker.start();
    await waitFor(async () => ((await job(jobId)).moved_count as number) >= 10);
    await worker.stop();

    const afterStop = await job(jobId);
    await new Promise((r) => setTimeout(r, 300));
    expect(await job(jobId)).toEqual(afterStop); // nothing runs after stop() resolved
    // Yielded (Section 6): queued and claimable at once, lease cleared, not counted as an attempt.
    expect(afterStop).toMatchObject({
      status: 'queued',
      lease_token: null,
      lease_owner: null,
      lease_expires_at: null,
      attempts: 0,
      last_error: null,
    });
    // Compared with the database clock: the host's and the database VM's clocks can differ by ms.
    const due = await fx.sql.query<{ due: boolean }>('SELECT available_at <= now() AS due FROM bulk_jobs WHERE id = $1', [jobId]);
    expect(due.rows[0]?.due).toBe(true);
    expect(logLines.map((l) => l.msg)).toEqual(expect.arrayContaining(['stop requested', 'job yielded']));
    expect((afterStop.moved_count as number) % 10).toBe(0); // only whole chunks committed
    expect(afterStop.moved_count as number).toBeLessThan(300);
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    expect(errors()).toEqual([]);
  });

  it('two replicas: jobs of different workspaces run concurrently, one workspace runs one job at a time', async () => {
    await dealsIn(fx.ws.a, fx.stage.a1, 60);
    await dealsIn(fx.ws.b, fx.stage.b1, 60);
    const a1 = await submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a2, filters: { stage_ids: [fx.stage.a1] } });
    const a2 = await submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.a2] } });
    const b1 = await submitJob(request, fx.ws.b, { destination_stage_id: fx.stage.b2, filters: {} });
    const workers = [newWorker('replica-1', { chunkSize: 5 }), newWorker('replica-2', { chunkSize: 5 })];

    let maxRunningInA = 0;
    workers.forEach((w) => w.start());
    try {
      await waitFor(async () => {
        const { rows } = await fx.sql.query<{ running_a: number; done: number }>(
          `SELECT count(*) FILTER (WHERE workspace_id = $1 AND status = 'running')::int AS running_a,
                  count(*) FILTER (WHERE id = ANY($2) AND status = 'completed')::int AS done
             FROM bulk_jobs`,
          [fx.ws.a, [a1.jobId, a2.jobId, b1.jobId]],
        );
        maxRunningInA = Math.max(maxRunningInA, rows[0]?.running_a ?? 0);
        return rows[0]?.done === 3;
      }, 20_000);
    } finally {
      await Promise.all(workers.map((w) => w.stop()));
    }

    expect(maxRunningInA).toBe(1);
    for (const j of [a1, a2, b1]) expect(await invariants(fx.sql, j.jobId)).toEqual(ALL_TRUE);
    const owners = new Set(logLines.filter((l) => l.msg === 'job claimed').map((l) => l.instance));
    expect(owners).toEqual(new Set(['replica-1', 'replica-2']));
    expect(errors()).toEqual([]);
  });
});
