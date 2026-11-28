import { type INestApplication } from '@nestjs/common';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';

/**
 * The 50,000-target cap (I4, D4): the bounded INSERT ... SELECT ... LIMIT 50001 itself detects
 * overflow. 50,001 rolls back the job and every item and leaves the key unused; exactly
 * 50,000 is accepted with a dense 1..50,000 sequence.
 */
describe('POST /bulk-moves: the 50,000-target cap', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
    // 50,001 deals in stage a1: owner 1 for the first 50,000, owner 2 for the last one.
    await fx.sql.query(
      `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
       SELECT $1, $2, CASE WHEN g <= 50000 THEN 1 ELSE 2 END, 'deal ' || g, g
         FROM generate_series(1, 50001) AS g`,
      [fx.ws.a, fx.stage.a1],
    );
    await fx.sql.query('ANALYZE opportunities');
  }, 60_000);
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  const submit = (filters: Record<string, unknown>, key: string) =>
    request('POST', '/bulk-moves', {
      workspace: fx.ws.a,
      headers: { 'idempotency-key': key },
      body: { destination_stage_id: fx.stage.a3, filters },
    });

  async function counts(): Promise<{ jobs: number; items: number }> {
    const { rows } = await fx.sql.query<{ jobs: number; items: number }>(
      `SELECT (SELECT count(*)::int FROM bulk_jobs) AS jobs, (SELECT count(*)::int FROM bulk_job_items) AS items`,
    );
    return rows[0]!;
  }

  it('rejects 50,001 targets with 422 too_many_targets, leaving no job, no items and the key unused', async () => {
    const res = await submit({}, 'cap-key');

    expect(res.status).toBe(422);
    expect(res.body).toEqual({
      error: {
        code: 'too_many_targets',
        message: 'The request matches more than 50000 opportunities.',
        details: { max: 50000 },
      },
    });
    expect(await counts()).toEqual({ jobs: 0, items: 0 });
  }, 60_000);

  it('accepts exactly 50,000 targets, reusing the rejected key, with a dense 1..50,000 sequence', async () => {
    const res = await submit({ owner_ids: [1] }, 'cap-key');

    expect(res.status).toBe(202);
    expect(res.headers.get('idempotent-replayed')).toBeNull();
    expect(res.body).toMatchObject({ status: 'queued', total_count: 50_000 });

    const { rows } = await fx.sql.query<{ n: number; min: number; max: number; opps: number; total: number }>(
      `SELECT count(*)::int AS n, min(seq) AS min, max(seq) AS max,
              count(DISTINCT opportunity_id)::int AS opps,
              (SELECT total_count FROM bulk_jobs WHERE id = $1) AS total
         FROM bulk_job_items WHERE job_id = $1`,
      [res.body.job_id],
    );
    expect(rows[0]).toEqual({ n: 50_000, min: 1, max: 50_000, opps: 50_000, total: 50_000 });
    expect(await counts()).toEqual({ jobs: 1, items: 50_000 });
  }, 60_000);

  it('excludes deals already in the destination before applying the cap', async () => {
    // With a1 as the destination, all 50,001 deals are excluded: a completed zero-target job.
    const res = await request('POST', '/bulk-moves', {
      workspace: fx.ws.a,
      headers: { 'idempotency-key': 'cap-dest-key' },
      body: { destination_stage_id: fx.stage.a1, filters: {} },
    });
    expect(res.status).toBe(202);
    expect(res.body).toMatchObject({ status: 'completed', total_count: 0 });
  }, 60_000);
});
