import { type INestApplication } from '@nestjs/common';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';

describe('GET /stages/:stage_id/opportunities', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  /** Ids in stage a1, ascending. Interleaved with other stages and workspace B. */
  let a1Ids: number[];

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
    // 130 deals in a1 interleaved with a2 and workspace B rows, so ids in a1 are not contiguous.
    a1Ids = [];
    for (let i = 0; i < 130; i += 1) {
      a1Ids.push(await fx.addOpportunity(fx.ws.a, fx.stage.a1, `a1-${i}`));
      if (i % 3 === 0) await fx.addOpportunity(fx.ws.a, fx.stage.a2, `a2-${i}`);
      if (i % 4 === 0) await fx.addOpportunity(fx.ws.b, fx.stage.b1, `b1-${i}`);
    }
  });
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  const list = (stage: number | string, query = '', workspace: number | null = fx.ws.a) =>
    request('GET', `/stages/${stage}/opportunities${query}`, { workspace });

  it('returns the first 50 by default, ascending by id, with a cursor to the next page', async () => {
    const res = await list(fx.stage.a1);
    expect(res.status).toBe(200);
    const ids = res.body.data.map((o) => o.id);
    expect(ids).toEqual(a1Ids.slice(0, 50));
    expect(res.body.next_cursor).toBe(a1Ids[49]);
  });

  it('returns full opportunity representations, all in the requested stage', async () => {
    const res = await list(fx.stage.a1, '?limit=3');
    for (const o of res.body.data as Record<string, unknown>[]) {
      expect(o).toEqual({
        id: expect.any(Number),
        stage_id: fx.stage.a1,
        owner_id: 7,
        name: expect.any(String),
        value_cents: 1000,
        status: 'open',
        version: 1,
        created_at: expect.any(String),
        updated_at: expect.any(String),
      });
    }
  });

  it('honours an explicit limit, including the bounds 1 and 200', async () => {
    expect((await list(fx.stage.a1, '?limit=7')).body.data).toHaveLength(7);
    const one = await list(fx.stage.a1, '?limit=1');
    expect(one.body).toMatchObject({ data: [{ id: a1Ids[0] }], next_cursor: a1Ids[0] });
    const all = await list(fx.stage.a1, '?limit=200');
    expect(all.body.data).toHaveLength(130);
    expect(all.body.next_cursor).toBeNull();
  });

  it('walks every page via next_cursor with no duplicates and nothing skipped', async () => {
    const seen: number[] = [];
    let cursor: number | null = null;
    let pages = 0;
    do {
      const query: string = cursor === null ? '?limit=25' : `?limit=25&after_id=${cursor}`;
      const res = await list(fx.stage.a1, query);
      expect(res.status).toBe(200);
      seen.push(...res.body.data.map((o) => o.id));
      cursor = res.body.next_cursor;
      pages += 1;
    } while (cursor !== null);

    expect(pages).toBe(6); // 25 × 5 + 5
    expect(seen).toEqual(a1Ids);
  });

  it('returns a null cursor when the last page is exactly full', async () => {
    const res = await list(fx.stage.a1, `?limit=30&after_id=${a1Ids[99]}`);
    expect(res.body.data).toHaveLength(30);
    expect(res.body.next_cursor).toBeNull();
  });

  it('starts strictly after after_id, which need not be an id in this stage', async () => {
    // Pick a gap: an id between two consecutive a1 ids belongs to another stage or workspace.
    const k = a1Ids.findIndex((id, i) => i + 1 < a1Ids.length && a1Ids[i + 1]! - id > 1);
    const res = await list(fx.stage.a1, `?limit=2&after_id=${a1Ids[k]! + 1}`);
    expect(res.body.data[0]?.id).toBe(a1Ids[k + 1]);
  });

  it('returns an empty page and a null cursor for an empty stage', async () => {
    expect((await list(fx.stage.a3)).body).toEqual({ data: [], next_cursor: null });
  });

  it('never returns another workspace’s opportunities', async () => {
    const res = await list(fx.stage.a1, '?limit=200');
    const { rows } = await fx.sql.query<{ id: number }>(
      'SELECT id::int AS id FROM opportunities WHERE workspace_id = $1',
      [fx.ws.b],
    );
    const foreign = new Set(rows.map((r) => r.id));
    expect(res.body.data.some((o) => foreign.has(o.id))).toBe(false);
  });

  it('returns 404 stage_not_found for a missing stage or another workspace’s stage', async () => {
    for (const stage of [987_654_321, fx.stage.b1]) {
      const res = await list(stage);
      expect(res.status).toBe(404);
      expect(res.body.error.code).toBe('stage_not_found');
    }
  });

  it.each([
    ['limit=0', { limit: 'must be an integer between 1 and 200' }],
    ['limit=201', { limit: 'must be an integer between 1 and 200' }],
    ['limit=-5', { limit: 'must be an integer between 1 and 200' }],
    ['limit=ten', { limit: 'must be an integer between 1 and 200' }],
    ['limit=', { limit: 'must be an integer between 1 and 200' }],
    ['limit=5&limit=6', { limit: 'must be an integer between 1 and 200' }],
    ['after_id=0', { after_id: 'must be an integer of at least 1' }],
    ['after_id=abc', { after_id: 'must be an integer of at least 1' }],
    ['after_id=99999999999999999999', { after_id: 'must be an integer of at least 1' }],
    ['offset=10', { offset: 'is not an allowed field' }],
  ])('rejects ?%s with 400 validation_failed', async (query, fields) => {
    const res = await list(fx.stage.a1, `?${query}`);
    expect(res.status).toBe(400);
    expect(res.body.error).toMatchObject({ code: 'validation_failed', details: { fields } });
  });

  it('rejects a malformed stage id with 400', async () => {
    const res = await list('abc');
    expect(res.status).toBe(400);
    expect(res.body.error.details).toEqual({ fields: { stage_id: 'must be a positive integer' } });
  });

  it('is served by an index range scan on opp_ws_stage_id with no sort step', async () => {
    // Planner choice depends on table size; forbidding the alternatives shows the index alone
    // answers this exact query shape in order, which is what keeps large pages cheap.
    await fx.sql.query('BEGIN');
    try {
      await fx.sql.query('SET LOCAL enable_seqscan = off');
      await fx.sql.query('SET LOCAL enable_bitmapscan = off');
      const { rows } = await fx.sql.query<{ 'QUERY PLAN': string }>(
        `EXPLAIN SELECT id FROM opportunities
          WHERE workspace_id = $1 AND stage_id = $2 AND id > $3 ORDER BY id LIMIT $4`,
        [fx.ws.a, fx.stage.a1, 0, 51],
      );
      const plan = rows.map((r) => r['QUERY PLAN']).join('\n');
      expect(plan).toMatch(/Index (Only )?Scan using opp_ws_stage_id/);
      expect(plan).not.toMatch(/Sort/);
    } finally {
      await fx.sql.query('ROLLBACK');
    }
  });
});
