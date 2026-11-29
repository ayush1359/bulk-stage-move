import { spawn } from 'node:child_process';
import { type INestApplication } from '@nestjs/common';
import { CHECK_NAMES, checkInvariants } from '../benchmark/invariants';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { distEntry, ROOT } from './helpers';
import { jobWithDeals, runSlice } from './worker-harness';

/**
 * The benchmark's invariant checker (M8) must pass on a correct job and catch each kind of
 * corruption. Every tamper runs in a transaction that is rolled back, except the CLI test, which
 * corrupts a copy of the database and checks the exit code.
 */
describe('benchmark invariant checker', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let job: { jobId: number; deals: number[]; source: number };

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    job = await jobWithDeals(fx, httpClient(api.base), 6);
    await runSlice(fx.db.url, 'inv', { chunkSize: 4 });
  }, 30_000);
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  /** Applies `tamper` inside a transaction, runs the checker in it, rolls back. */
  async function violationsAfter(tamper: string, params: unknown[] = []): Promise<string[]> {
    await fx.sql.query('BEGIN');
    try {
      await fx.sql.query(tamper, params);
      return (await checkInvariants(fx.sql)).map((v) => v.check);
    } finally {
      await fx.sql.query('ROLLBACK');
    }
  }

  it('passes on a correctly completed job', async () => {
    expect((await fx.sql.query('SELECT status, moved_count FROM bulk_jobs WHERE id = $1', [job.jobId])).rows[0]).toEqual({
      status: 'completed',
      moved_count: 6,
    });
    expect(await checkInvariants(fx.sql)).toEqual([]);
    expect(await checkInvariants(fx.sql, [job.jobId])).toEqual([]);
    expect(CHECK_NAMES).toHaveLength(8);
  });

  it('a counter that disagrees with the items', async () => {
    expect(await violationsAfter('UPDATE bulk_jobs SET moved_count = moved_count - 1, skipped_count = skipped_count + 1 WHERE id = $1', [job.jobId])).toEqual([
      'job counters match item outcomes and transitions',
    ]);
  });

  it('a completed job with a pending item', async () => {
    expect(
      await violationsAfter(
        "UPDATE bulk_job_items SET status = 'pending', reason = NULL, processed_at = NULL WHERE job_id = $1 AND seq = 2",
        [job.jobId],
      ),
    ).toEqual([
      'job counters match item outcomes and transitions',
      // Its transition now has no moved item (a pending item itself is a legal state).
      'every bulk transition belongs to a moved item of its job',
    ]);
  });

  it('a moved item whose transition is missing', async () => {
    expect(await violationsAfter('DELETE FROM stage_transitions WHERE bulk_job_id = $1 AND opportunity_id = $2', [job.jobId, job.deals[0]])).toEqual([
      'job counters match item outcomes and transitions',
      'every moved item has its bulk transition (from its snapshot stage to the destination)',
    ]);
  });

  it('a second bulk transition for the same deal (with the unique index removed)', async () => {
    expect(
      await violationsAfter(`
        DROP INDEX st_bulk_once;
        INSERT INTO stage_transitions (workspace_id, opportunity_id, from_stage_id, to_stage_id, source, bulk_job_id)
        SELECT workspace_id, opportunity_id, from_stage_id, to_stage_id, source, bulk_job_id
          FROM stage_transitions WHERE bulk_job_id = ${job.jobId} LIMIT 1`),
    ).toEqual([
      'job counters match item outcomes and transitions',
      'no opportunity has two bulk transitions from one job',
      'nothing was written to a finished job after it finished', // the extra row is dated now
    ]);
  });

  it('a moved deal that is no longer in the destination with no transition explaining it', async () => {
    expect(await violationsAfter('UPDATE opportunities SET stage_id = $2 WHERE id = $1', [job.deals[1], job.source])).toEqual([
      'item outcomes match the opportunities’ current state',
    ]);
    // A later manual move does explain it.
    expect(
      await violationsAfter(
        `WITH m AS (UPDATE opportunities SET stage_id = $2 WHERE id = $1 RETURNING workspace_id, id)
         INSERT INTO stage_transitions (workspace_id, opportunity_id, from_stage_id, to_stage_id, source)
         SELECT workspace_id, id, $3, $2, 'manual' FROM m`,
        [job.deals[1], job.source, fx.stage.a2],
      ),
    ).toEqual([]);
  });

  it('an item pointing at another workspace’s opportunity', async () => {
    const foreign = await fx.addOpportunity(fx.ws.b, fx.stage.b1);
    expect(
      await violationsAfter("UPDATE bulk_job_items SET opportunity_id = $2 WHERE job_id = $1 AND seq = 3", [job.jobId, foreign]),
    ).toEqual(expect.arrayContaining(['jobs, items, stages and transitions stay inside the job’s workspace']));
  });

  it('lease fields left on a finished job', async () => {
    expect(await violationsAfter("UPDATE bulk_jobs SET lease_owner = 'ghost' WHERE id = $1", [job.jobId])).toEqual([
      'lease fields are consistent with the status',
    ]);
  });

  it('a write dated after the job finished (a stale worker)', async () => {
    expect(
      await violationsAfter(
        "UPDATE bulk_job_items SET processed_at = (SELECT finished_at FROM bulk_jobs WHERE id = $1) + interval '1 second' WHERE job_id = $1 AND seq = 1",
        [job.jobId],
      ),
    ).toEqual(['nothing was written to a finished job after it finished']);
  });

  it('the CLI exits 0 on a clean database and 1 on a corrupted one', async () => {
    const cli = () =>
      new Promise<{ code: number | null; out: string }>((done) => {
        const child = spawn(process.execPath, [distEntry('../dist-bench/benchmark/invariants.js')], {
          cwd: ROOT,
          env: { PATH: process.env.PATH ?? '', INVARIANTS_URL: fx.db.url },
        });
        let out = '';
        child.stdout.on('data', (d: Buffer) => (out += d.toString()));
        child.on('close', (code) => done({ code, out }));
      });
    const clean = await cli();
    expect(clean.code).toBe(0);
    expect(JSON.parse(clean.out)).toMatchObject({ jobs: 1, checks: 8, violations: [] });
    // A committed corruption (this is the suite's last test; it is undone afterwards).
    await fx.sql.query("UPDATE bulk_jobs SET lease_owner = 'ghost' WHERE id = $1", [job.jobId]);
    try {
      const corrupted = await cli();
      expect(corrupted.code).toBe(1);
      expect((JSON.parse(corrupted.out) as { violations: { check: string }[] }).violations.map((v) => v.check)).toEqual([
        'lease fields are consistent with the status',
      ]);
    } finally {
      await fx.sql.query('UPDATE bulk_jobs SET lease_owner = NULL WHERE id = $1', [job.jobId]);
    }
  }, 30_000);
});
