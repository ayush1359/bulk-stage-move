import { type INestApplication } from '@nestjs/common';
import { Client, type Pool } from 'pg';
import { claimJob } from '../src/worker/claim';
import { processNextChunk } from '../src/worker/chunk';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { parkActiveJobs, submitJob, workerPool } from './worker-harness';

const TTL = 30_000;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

/** Claiming (Section 6, D3, D8, D13): SKIP LOCKED, fresh lease tokens, one running job per workspace. */
describe('job claim', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  let pool: Pool;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
    pool = workerPool(fx.db.url, 'claim-test');
    for (let i = 0; i < 6; i += 1) {
      await fx.addOpportunity(fx.ws.a, fx.stage.a1, `a-${i}`);
      await fx.addOpportunity(fx.ws.b, fx.stage.b1, `b-${i}`);
    }
  });
  afterAll(async () => {
    await pool?.end();
    await app?.close();
    await fx?.close();
  });
  beforeEach(() => parkActiveJobs(fx.sql));

  const jobInA = () => submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a2, filters: {} });
  const jobInB = () => submitJob(request, fx.ws.b, { destination_stage_id: fx.stage.b2, filters: {} });

  async function jobRow(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  async function runningIn(workspace: number): Promise<number> {
    const { rows } = await fx.sql.query<{ n: number }>(
      "SELECT count(*)::int AS n FROM bulk_jobs WHERE workspace_id = $1 AND status = 'running'",
      [workspace],
    );
    return rows[0]?.n ?? 0;
  }

  it('claims a due queued job: running, fresh token, lease, owner, started_at; a first claim is not an attempt', async () => {
    const { jobId } = await jobInA();
    const before = Date.now();

    const claimed = await claimJob(pool, 'worker-1', TTL);

    expect(claimed).toEqual({
      jobId,
      workspaceId: fx.ws.a,
      destStageId: fx.stage.a2,
      leaseToken: expect.stringMatching(UUID),
      attempts: 0,
      cursorSeq: 0,
      lastError: null,
    });
    const row = await jobRow(jobId);
    expect(row).toMatchObject({ status: 'running', lease_token: claimed?.leaseToken, lease_owner: 'worker-1', attempts: 0 });
    const expires = (row.lease_expires_at as Date).getTime();
    expect(expires).toBeGreaterThan(before + TTL - 5_000);
    expect(expires).toBeLessThan(Date.now() + TTL + 5_000);
    expect(row.started_at).toBeInstanceOf(Date);
  });

  it('does not claim a job whose available_at is in the future', async () => {
    const { jobId } = await jobInA();
    await fx.sql.query("UPDATE bulk_jobs SET available_at = now() + interval '1 hour' WHERE id = $1", [jobId]);
    expect(await claimJob(pool, 'worker-1', TTL)).toBeNull();
    expect((await jobRow(jobId)).status).toBe('queued');
  });

  it('never claims a zero-target job: it is completed at submission', async () => {
    const zero = await submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a2, filters: { owner_ids: [999] } });
    expect(zero.total).toBe(0);
    expect(await claimJob(pool, 'worker-1', TTL)).toBeNull();
    expect((await jobRow(zero.jobId)).status).toBe('completed');
  });

  it('does not take a running job whose lease is still valid', async () => {
    await jobInA();
    expect(await claimJob(pool, 'worker-1', TTL)).not.toBeNull();
    expect(await claimJob(pool, 'worker-2', TTL)).toBeNull();
  });

  it('reclaims an expired lease with a new token, counts the attempt, and fences out the old owner', async () => {
    const { jobId } = await jobInA();
    const first = await claimJob(pool, 'worker-1', TTL);
    const startedAt = (await jobRow(jobId)).started_at as Date;
    await fx.sql.query("UPDATE bulk_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [jobId]);

    const second = await claimJob(pool, 'worker-2', TTL);

    expect(second).toMatchObject({ jobId, attempts: 1 });
    expect(second?.leaseToken).not.toBe(first?.leaseToken);
    const row = await jobRow(jobId);
    expect(row).toMatchObject({ status: 'running', lease_owner: 'worker-2', lease_token: second?.leaseToken });
    expect(row.started_at).toEqual(startedAt); // set once, by the first claim

    // The previous owner's next chunk fails its fence and writes nothing.
    const stale = await processNextChunk(pool, first!, { chunkSize: 500, leaseTtlMs: TTL });
    expect(stale).toEqual({ kind: 'lease_lost' });
    expect((await jobRow(jobId)).moved_count).toBe(0);
  });

  it('runs at most one job per workspace, while other workspaces proceed', async () => {
    const a1 = await jobInA();
    await jobInA();
    const b1 = await jobInB();

    const claims = [await claimJob(pool, 'w', TTL), await claimJob(pool, 'w', TTL), await claimJob(pool, 'w', TTL)];

    expect(claims.map((c) => c?.jobId ?? null)).toEqual([a1.jobId, b1.jobId, null]);
    expect(await runningIn(fx.ws.a)).toBe(1);
    expect(await runningIn(fx.ws.b)).toBe(1);
  });

  it('treats losing the per-workspace unique-index race (23505) as "nothing claimed"', async () => {
    // Session 1 starts running job A1 but has not committed. The claimer's NOT EXISTS cannot see
    // that yet; SKIP LOCKED passes over A1's locked row and picks A2; making A2 running then waits
    // on bj_one_running_per_ws and fails with 23505 once session 1 commits.
    const a1 = await jobInA();
    const a2 = await jobInA();
    const session = new Client({ connectionString: fx.db.url });
    await session.connect();
    try {
      await session.query('BEGIN');
      await session.query(
        `UPDATE bulk_jobs SET status = 'running', lease_token = gen_random_uuid(),
                lease_expires_at = now() + interval '30 seconds' WHERE id = $1`,
        [a1.jobId],
      );
      const claim = claimJob(pool, 'loser', TTL);
      await new Promise((r) => setTimeout(r, 300));
      await session.query('COMMIT');

      expect(await claim).toBeNull();
      expect((await jobRow(a2.jobId)).status).toBe('queued');
      expect(await runningIn(fx.ws.a)).toBe(1);
    } finally {
      await session.end();
    }
  });

  it('T4: 20 concurrent claimers over 7 jobs in A and 1 in B: one running per workspace, one owner per job', async () => {
    const claimers = await Promise.all(
      Array.from({ length: 20 }, async () => {
        const c = new Client({ connectionString: fx.db.url });
        await c.connect();
        return c;
      }),
    );
    try {
      for (let round = 0; round < 10; round += 1) {
        await parkActiveJobs(fx.sql);
        const aJobs = [];
        for (let i = 0; i < 7; i += 1) aJobs.push((await jobInA()).jobId);
        const bJob = (await jobInB()).jobId;

        const claims = await Promise.all(claimers.map((c, i) => claimJob(c, `claimer-${i}`, TTL)));
        const won = claims.filter((c) => c !== null);

        // Exactly one job per workspace was claimed, each by exactly one claimer.
        expect(won).toHaveLength(2);
        expect(new Set(won.map((c) => c.jobId)).size).toBe(2);
        expect(won.filter((c) => c.workspaceId === fx.ws.a)).toHaveLength(1);
        expect(won.find((c) => c.workspaceId === fx.ws.b)?.jobId).toBe(bJob);
        expect(aJobs).toContain(won.find((c) => c.workspaceId === fx.ws.a)?.jobId);
        expect(await runningIn(fx.ws.a)).toBe(1);
        expect(await runningIn(fx.ws.b)).toBe(1);

        // The token each winner holds is the one stored on its job.
        for (const c of won) expect((await jobRow(c.jobId)).lease_token).toBe(c.leaseToken);
        expect(new Set(won.map((c) => c.leaseToken)).size).toBe(2);
      }
    } finally {
      await Promise.all(claimers.map((c) => c.end()));
    }
  });
});
