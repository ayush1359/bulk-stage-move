import { type INestApplication } from '@nestjs/common';
import { Client } from 'pg';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';

/** The manual move transaction (Section 8): lock, version bump, one manual transition, atomically. */
describe('POST /opportunities/:id/move', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
  });
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  const move = (id: number | string, body: unknown, workspace: number | null = fx.ws.a) =>
    request('POST', `/opportunities/${id}/move`, { workspace, body });

  async function state(id: number): Promise<{ stage: number; version: number; updated_at: Date }> {
    const { rows } = await fx.sql.query<{ stage: number; version: number; updated_at: Date }>(
      'SELECT stage_id::int AS stage, version, updated_at FROM opportunities WHERE id = $1',
      [id],
    );
    return rows[0]!;
  }
  async function transitions(id: number): Promise<Record<string, unknown>[]> {
    const { rows } = await fx.sql.query<Record<string, unknown>>(
      `SELECT workspace_id::int AS ws, from_stage_id::int AS "from", to_stage_id::int AS "to",
              source, bulk_job_id FROM stage_transitions WHERE opportunity_id = $1 ORDER BY id`,
      [id],
    );
    return rows;
  }

  it('moves the deal: new stage, version + 1, exactly one manual transition, all in the response', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    const before = await state(id);

    const res = await move(id, { to_stage_id: fx.stage.a2 });

    expect(res.status).toBe(200);
    expect(res.body.opportunity).toMatchObject({ id, stage_id: fx.stage.a2, version: 2, name: 'Deal' });
    expect(res.body.transition).toEqual({
      id: expect.any(Number),
      opportunity_id: id,
      from_stage_id: fx.stage.a1,
      to_stage_id: fx.stage.a2,
      source: 'manual',
      created_at: expect.any(String),
    });
    const after = await state(id);
    expect(after.stage).toBe(fx.stage.a2);
    expect(after.version).toBe(before.version + 1);
    expect(after.updated_at.getTime()).toBeGreaterThan(before.updated_at.getTime());
    expect(await transitions(id)).toEqual([
      { ws: fx.ws.a, from: fx.stage.a1, to: fx.stage.a2, source: 'manual', bulk_job_id: null },
    ]);
  });

  it('records each successive move with its own from/to and bumps version once per move', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    await move(id, { to_stage_id: fx.stage.a2 });
    const res = await move(id, { to_stage_id: fx.stage.a3 });

    expect(res.body.opportunity.version).toBe(3);
    expect((await transitions(id)).map((t) => [t.from, t.to])).toEqual([
      [fx.stage.a1, fx.stage.a2],
      [fx.stage.a2, fx.stage.a3],
    ]);
  });

  it('treats a move to the current stage as a no-op: no version bump, no updated_at change, no transition', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    const before = await state(id);

    const res = await move(id, { to_stage_id: fx.stage.a1 });

    expect(res.status).toBe(200);
    expect(res.body.transition).toBeNull();
    expect(res.body.opportunity).toMatchObject({ id, stage_id: fx.stage.a1, version: 1 });
    expect(await state(id)).toEqual(before);
    expect(await transitions(id)).toEqual([]);
  });

  it('returns 404 for a missing opportunity and for another workspace’s opportunity', async () => {
    const foreign = await fx.addOpportunity(fx.ws.b, fx.stage.b1);
    const before = await state(foreign);
    for (const id of [987_654_321, foreign]) {
      const res = await move(id, { to_stage_id: fx.stage.a2 });
      expect(res.status).toBe(404);
      expect(res.body.error.code).toBe('opportunity_not_found');
    }
    expect(await state(foreign)).toEqual(before);
  });

  it('returns 422 invalid_stage for a missing destination or another workspace’s stage, writing nothing', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    const before = await state(id);
    for (const to_stage_id of [987_654_321, fx.stage.b1]) {
      const res = await move(id, { to_stage_id });
      expect(res.status).toBe(422);
      expect(res.body.error.code).toBe('invalid_stage');
    }
    expect(await state(id)).toEqual(before);
    expect(await transitions(id)).toEqual([]);
  });

  it.each([
    ['missing to_stage_id', {}, { to_stage_id: 'is required' }],
    ['to_stage_id zero', { to_stage_id: 0 }, { to_stage_id: 'must be a positive integer' }],
    ['to_stage_id string', { to_stage_id: '2' }, { to_stage_id: 'must be a positive integer' }],
    ['extra field', { to_stage_id: 2, version: 1 }, { version: 'is not an allowed field' }],
  ])('rejects %s with 400 validation_failed', async (_label, body, fields) => {
    const res = await move(1, body);
    expect(res.status).toBe(400);
    expect(res.body.error).toMatchObject({ code: 'validation_failed', details: { fields } });
  });

  it.each(['abc', '0', '-3', '1.5', '99999999999999999999'])('rejects path id "%s" with 400', async (id) => {
    const res = await move(id, { to_stage_id: fx.stage.a2 });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatchObject({ code: 'validation_failed', details: { fields: { id: 'must be a positive integer' } } });
  });

  it('rolls back the opportunity update when the transition insert fails', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    const before = await state(id);
    // Test-only trigger: the transition insert fails after the opportunity UPDATE succeeded.
    await fx.sql.query(`
      CREATE FUNCTION fail_transition_for_test() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.opportunity_id = ${id} THEN RAISE EXCEPTION 'injected transition failure'; END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER fail_transition_for_test BEFORE INSERT ON stage_transitions
        FOR EACH ROW EXECUTE FUNCTION fail_transition_for_test();`);
    try {
      const res = await move(id, { to_stage_id: fx.stage.a2 });

      expect(res.status).toBe(500);
      expect(res.body).toEqual({
        error: { code: 'internal_error', message: 'An unexpected error occurred.', details: {} },
      });
      expect(await state(id)).toEqual(before); // stage and version unchanged
      expect(await transitions(id)).toEqual([]);
    } finally {
      await fx.sql.query(`
        DROP TRIGGER fail_transition_for_test ON stage_transitions;
        DROP FUNCTION fail_transition_for_test();`);
    }
    // The pooled connection used by the failed transaction is healthy again.
    expect((await move(id, { to_stage_id: fx.stage.a2 })).status).toBe(200);
  });

  it('returns 503 busy_retry after lock_timeout when the row is locked, leaving no partial state', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    const before = await state(id);
    const holder = new Client({ connectionString: fx.db.url });
    await holder.connect();
    try {
      // Stands in for a bulk chunk holding the row (Section 8, "the chunk is in flight").
      await holder.query('BEGIN');
      await holder.query('SELECT 1 FROM opportunities WHERE workspace_id = $1 AND id = $2 FOR UPDATE', [fx.ws.a, id]);

      const started = Date.now();
      const res = await move(id, { to_stage_id: fx.stage.a2 });
      const waited = Date.now() - started;

      expect(res.status).toBe(503);
      expect(res.body.error.code).toBe('busy_retry');
      expect(waited).toBeGreaterThanOrEqual(1_900);
      expect(waited).toBeLessThan(6_000);
    } finally {
      await holder.query('ROLLBACK');
      await holder.end();
    }
    expect(await state(id)).toEqual(before);
    expect(await transitions(id)).toEqual([]);

    // Once the lock is released, the same request succeeds.
    expect((await move(id, { to_stage_id: fx.stage.a2 })).body.opportunity.version).toBe(2);
  });

  it('serializes concurrent moves of one deal: each applies once, versions are sequential', async () => {
    const id = await fx.addOpportunity(fx.ws.a, fx.stage.a1);
    const results = await Promise.all([
      move(id, { to_stage_id: fx.stage.a2 }),
      move(id, { to_stage_id: fx.stage.a3 }),
    ]);
    expect(results.map((r) => r.status)).toEqual([200, 200]);
    expect(results.map((r) => r.body.opportunity.version).sort()).toEqual([2, 3]);
    const history = await transitions(id);
    expect(history).toHaveLength(2);
    // The second move's from-stage is the first move's to-stage: no lost update.
    expect(history[1]?.from).toBe(history[0]?.to);
    expect((await state(id)).version).toBe(3);
  });
});
