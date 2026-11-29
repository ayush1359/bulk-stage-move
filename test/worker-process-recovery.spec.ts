import { type INestApplication } from '@nestjs/common';
import { Client } from 'pg';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { type RunningProcess, startProcess } from './helpers';
import { ALL_TRUE, invariants, jobWithDeals, makeDue, parkActiveJobs } from './worker-harness';

/**
 * M6 with real worker processes (dist/main.worker.js): a real SIGKILL (T6), a real SIGTERM, and a
 * real restart. A test session holding a row lock is what pins a worker inside a chunk transaction
 * at a known point: PostgreSQL itself shows the worker's backend waiting on that lock.
 */
describe('worker processes: kill, yield and restart (M6)', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  const running: RunningProcess[] = [];
  const clients: Client[] = [];

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
  });
  afterAll(async () => {
    for (const proc of running) if (proc.child.exitCode === null && proc.child.signalCode === null) proc.child.kill('SIGKILL');
    await Promise.all(running.map((p) => p.exit));
    await Promise.all(clients.map((c) => c.end().catch(() => undefined)));
    await app?.close();
    await fx?.close();
  });
  beforeEach(() => parkActiveJobs(fx.sql));

  function worker(instanceId: string, env: Record<string, string> = {}): RunningProcess {
    const proc = startProcess('main.worker.js', {
      DATABASE_URL: fx.db.url,
      INSTANCE_ID: instanceId,
      WORKER_POLL_INTERVAL_MS: '100',
      ...env,
    });
    running.push(proc);
    return proc;
  }

  /** A session holding one deal's row lock in an open transaction. */
  async function holdRow(dealId: number): Promise<{ pid: number; release: () => Promise<void> }> {
    const client = new Client({ connectionString: fx.db.url });
    await client.connect();
    clients.push(client);
    const { rows } = await client.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
    await client.query('BEGIN');
    await client.query('SELECT 1 FROM opportunities WHERE id = $1 FOR UPDATE', [dealId]);
    return { pid: rows[0]!.pid, release: async () => void (await client.query('ROLLBACK')) };
  }

  /** Waits until the worker's backend is inside a chunk transaction, blocked on `holderPid`'s lock. */
  async function workerBlockedOn(instanceId: string, holderPid: number): Promise<number> {
    const deadline = Date.now() + 20_000;
    for (;;) {
      const { rows } = await fx.sql.query<{ pid: number }>(
        `SELECT pid FROM pg_stat_activity
          WHERE application_name = $1 AND wait_event_type = 'Lock' AND $2 = ANY (pg_blocking_pids(pid))
            AND xact_start IS NOT NULL`,
        [`bsm-worker:${instanceId}`, holderPid],
      );
      if (rows[0]) return rows[0].pid;
      if (Date.now() > deadline) throw new Error(`worker ${instanceId} never blocked on ${holderPid}`);
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  async function backendGone(pid: number): Promise<void> {
    const deadline = Date.now() + 10_000;
    while ((await fx.sql.query('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [pid])).rowCount !== 0) {
      if (Date.now() > deadline) throw new Error(`backend ${pid} still present`);
      await new Promise((r) => setTimeout(r, 20));
    }
  }

  async function jobRow(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  /** Committed effects of a job, counted from items, transitions and the deals themselves. */
  async function committed(jobId: number) {
    const { rows } = await fx.sql.query<Record<string, number>>(
      `SELECT (SELECT count(*)::int FROM bulk_job_items WHERE job_id = $1 AND status = 'moved') AS moved_items,
              (SELECT count(*)::int FROM bulk_job_items WHERE job_id = $1 AND status = 'pending') AS pending_items,
              (SELECT count(*)::int FROM stage_transitions WHERE bulk_job_id = $1) AS transitions,
              (SELECT count(DISTINCT opportunity_id)::int FROM stage_transitions WHERE bulk_job_id = $1) AS distinct_deals,
              (SELECT count(*)::int FROM opportunities o JOIN bulk_job_items i ON i.opportunity_id = o.id
                WHERE i.job_id = $1 AND o.stage_id = $2) AS deals_in_destination,
              (SELECT coalesce(max(seq), 0)::int FROM bulk_job_items WHERE job_id = $1 AND status = 'moved') AS last_moved_seq`,
      [jobId, fx.stage.a2],
    );
    return rows[0]!;
  }

  const byMsg = (msg: string, jobId: number) => (l: Record<string, unknown>) => l.msg === msg && l.jobId === jobId;

  it('T6: SIGKILL mid-chunk after 3,000 of 5,000 moves; a new worker resumes with attempts = 1 (R2, I5, I14)', async () => {
    const { jobId, deals } = await jobWithDeals(fx, request, 5_000);
    // Chunk 31 (seqs 3001-3100) starts with this deal: the worker commits 30 chunks, then waits here.
    const holder = await holdRow(deals[3_000]!);
    const victim = worker('T6-A', { WORKER_CHUNK_SIZE: '100', WORKER_LEASE_TTL_MS: '3000' });

    const backend = await workerBlockedOn('T6-A', holder.pid);
    // The open chunk has already renewed the lease and moved part of chunk 31 when the process dies.
    expect(await jobRow(jobId)).toMatchObject({ status: 'running', moved_count: 3_000, cursor_seq: 3_000 });
    const tokenA = (await jobRow(jobId)).lease_token;
    victim.child.kill('SIGKILL');
    expect(await victim.exit).toBeNull(); // killed by the signal, no exit code
    expect(victim.child.signalCode).toBe('SIGKILL');

    // PostgreSQL ends the dead client's session and rolls its transaction back.
    await backendGone(backend);
    await holder.release();
    expect(await committed(jobId)).toEqual({
      moved_items: 3_000,
      pending_items: 2_000,
      transitions: 3_000,
      distinct_deals: 3_000,
      deals_in_destination: 3_000,
      last_moved_seq: 3_000,
    });
    expect(await jobRow(jobId)).toMatchObject({
      status: 'running', // no reaper: the job waits for its lease to expire
      lease_token: tokenA,
      lease_owner: 'T6-A',
      moved_count: 3_000,
      cursor_seq: 3_000,
      attempts: 0,
    });
    expect(victim.logs.filter((l) => l.msg === 'chunk committed')).toHaveLength(30);

    // A replacement worker claims it once the 3s lease expires (no fixture shortcut) and finishes it.
    const replacement = worker('T6-B', { WORKER_CHUNK_SIZE: '100' });
    const claimed = await replacement.waitForLog(byMsg('job claimed', jobId), 20_000);
    expect(claimed).toMatchObject({ attempt: 1, cursorSeq: 3_000 });
    await replacement.waitForLog(byMsg('job completed', jobId), 30_000);

    expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 5_000, attempts: 1, lease_token: null });
    expect(await committed(jobId)).toEqual({
      moved_items: 5_000,
      pending_items: 0,
      transitions: 5_000,
      distinct_deals: 5_000,
      deals_in_destination: 5_000,
      last_moved_seq: 5_000,
    });
    expect(replacement.logs.filter((l) => l.msg === 'chunk committed')).toHaveLength(20);
    expect(replacement.logs.filter((l) => l.level === 'error')).toEqual([]);
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);

    replacement.child.kill('SIGTERM');
    expect(await replacement.exit).toBe(0);
  }, 60_000);

  it('SIGTERM: the chunk in flight commits, no other starts, the job yields; a new worker claims it at once', async () => {
    const { jobId, deals } = await jobWithDeals(fx, request, 1_000);
    const holder = await holdRow(deals[500]!); // first deal of chunk 6
    const leaving = worker('TERM-A', { WORKER_CHUNK_SIZE: '100' }); // default 30s lease

    await workerBlockedOn('TERM-A', holder.pid);
    expect(await jobRow(jobId)).toMatchObject({ moved_count: 500 });
    leaving.child.kill('SIGTERM');
    // The worker has acknowledged the signal while its chunk 6 is still waiting on the lock.
    await leaving.waitForLog((l) => l.msg === 'stop requested');
    await holder.release(); // chunk 6 can now finish
    expect(await leaving.exit).toBe(0);

    const yielded = await jobRow(jobId);
    expect(yielded).toMatchObject({
      status: 'queued',
      lease_token: null,
      lease_owner: null,
      lease_expires_at: null,
      attempts: 0, // an interruption is not an attempt
      last_error: null,
      moved_count: 600, // chunk 6 committed after the signal
      cursor_seq: 600,
    });
    // Compared with the database clock: the host's and the database VM's clocks can differ by ms.
    const due = await fx.sql.query<{ due: boolean }>('SELECT available_at <= now() AS due FROM bulk_jobs WHERE id = $1', [jobId]);
    expect(due.rows[0]?.due).toBe(true);
    const msgs = leaving.logs.map((l) => l.msg);
    expect(leaving.logs.filter((l) => l.msg === 'chunk committed')).toHaveLength(6);
    expect(msgs.indexOf('job yielded')).toBeGreaterThan(msgs.lastIndexOf('chunk committed'));
    expect(msgs).toEqual(expect.arrayContaining(['shutdown started', 'job yielded', 'database pool closed', 'shutdown complete']));

    // Claimable immediately, not after the 30s lease.
    const started = Date.now();
    const next = worker('TERM-B', { WORKER_CHUNK_SIZE: '100' });
    expect(await next.waitForLog(byMsg('job claimed', jobId))).toMatchObject({ attempt: 0, cursorSeq: 600 });
    expect(Date.now() - started).toBeLessThan(10_000);
    await next.waitForLog(byMsg('job completed', jobId));
    expect(await jobRow(jobId)).toMatchObject({ status: 'completed', moved_count: 1_000, attempts: 0 });
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    next.child.kill('SIGTERM');
    expect(await next.exit).toBe(0);
  }, 60_000);

  it('a reduced chunk size survives a process restart: the new process runs half the size that timed out', async () => {
    const { jobId, deals } = await jobWithDeals(fx, request, 400);
    const holder = await holdRow(deals[0]!);
    // A long poll: after its retry write this worker claims once more (not yet due) and then sleeps.
    const first = worker('SIZE-A', { WORKER_CHUNK_SIZE: '200', WORKER_POLL_INTERVAL_MS: '60000' });
    const retried = await first.waitForLog(byMsg('job retry scheduled', jobId));
    expect(retried).toMatchObject({ code: '55P03', attempts: 1, nextChunkSize: 100 });
    first.child.kill('SIGTERM');
    expect(await first.exit).toBe(0);
    await holder.release();
    expect(await jobRow(jobId)).toMatchObject({
      status: 'queued',
      attempts: 1,
      moved_count: 0,
      last_error: { code: '55P03', chunk_size: 200 },
    });

    await makeDue(fx.sql, jobId);
    const second = worker('SIZE-B', { WORKER_CHUNK_SIZE: '200' }); // same configuration, new process
    expect(await second.waitForLog(byMsg('job claimed', jobId))).toMatchObject({ chunkSize: 100, attempt: 1 });
    await second.waitForLog(byMsg('job completed', jobId));
    expect(second.logs.filter((l) => l.msg === 'chunk committed').map((l) => l.moved)).toEqual([100, 100, 100, 100]);
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    second.child.kill('SIGTERM');
    expect(await second.exit).toBe(0);
  }, 60_000);
});
