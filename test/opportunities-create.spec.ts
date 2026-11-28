import { type INestApplication } from '@nestjs/common';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';

describe('POST /opportunities', () => {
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

  const valid = (): Record<string, unknown> => ({
    name: 'Acme Deal',
    stage_id: fx.stage.a1,
    owner_id: 42,
    value_cents: 500_000,
  });
  const create = (body: unknown, workspace: number | null = fx.ws.a) =>
    request('POST', '/opportunities', { workspace, body });

  it('creates the opportunity: 201, status open by default, version 1, timestamps set', async () => {
    const started = Date.now();
    const res = await create(valid());

    expect(res.status).toBe(201);
    expect(res.body).toEqual({
      id: expect.any(Number),
      stage_id: fx.stage.a1,
      owner_id: 42,
      name: 'Acme Deal',
      value_cents: 500_000,
      status: 'open',
      version: 1,
      created_at: expect.any(String),
      updated_at: expect.any(String),
    });
    const created = Date.parse(res.body.created_at);
    expect(created).toBeGreaterThanOrEqual(started - 5_000);
    expect(res.body.updated_at).toBe(res.body.created_at);
    expect(res.body.created_at).toMatch(/Z$/); // ISO-8601 UTC
  });

  it('persists the row in the header workspace, and writes no transition', async () => {
    const res = await create({ ...valid(), status: 'won' });
    const { rows } = await fx.sql.query(
      'SELECT workspace_id::int AS ws, stage_id::int AS stage, status, version FROM opportunities WHERE id = $1',
      [res.body.id],
    );
    expect(rows).toEqual([{ ws: fx.ws.a, stage: fx.stage.a1, status: 'won', version: 1 }]);
    const transitions = await fx.sql.query('SELECT 1 FROM stage_transitions WHERE opportunity_id = $1', [res.body.id]);
    expect(transitions.rowCount).toBe(0);
  });

  it.each(['open', 'won', 'lost', 'abandoned'])('accepts status %s', async (status) => {
    expect((await create({ ...valid(), status })).body.status).toBe(status);
  });

  it('accepts the boundaries: 200-character name (code points), value 0, safe-integer maximum', async () => {
    const res = await create({ ...valid(), name: '🙂'.repeat(200), value_cents: 0, owner_id: Number.MAX_SAFE_INTEGER });
    expect(res.status).toBe(201);
    expect(res.body).toMatchObject({ value_cents: 0, owner_id: Number.MAX_SAFE_INTEGER });
  });

  it.each([
    ['name missing', { name: undefined }, 'name', 'is required'],
    ['name empty', { name: '' }, 'name', 'must be between 1 and 200 characters'],
    ['name too long', { name: 'x'.repeat(201) }, 'name', 'must be between 1 and 200 characters'],
    ['name not a string', { name: 5 }, 'name', 'must be a string'],
    ['name with NUL', { name: 'a\u0000b' }, 'name', 'must not contain NUL characters'],
    ['stage_id zero', { stage_id: 0 }, 'stage_id', 'must be a positive integer'],
    ['stage_id as string', { stage_id: '1' }, 'stage_id', 'must be a positive integer'],
    ['owner_id zero', { owner_id: 0 }, 'owner_id', 'must be a positive integer'],
    ['owner_id fractional', { owner_id: 1.5 }, 'owner_id', 'must be a positive integer'],
    ['owner_id missing', { owner_id: undefined }, 'owner_id', 'is required'],
    ['value_cents negative', { value_cents: -1 }, 'value_cents', 'must be a non-negative integer'],
    ['value_cents unsafe', { value_cents: 2 ** 53 }, 'value_cents', 'must be a non-negative integer'],
    ['status unknown', { status: 'pending' }, 'status', 'must be one of open, won, lost, abandoned'],
    ['status null', { status: null }, 'status', 'must be one of open, won, lost, abandoned'],
    ['unknown field', { version: 9 }, 'version', 'is not an allowed field'],
  ])('rejects %s with 400 validation_failed', async (_label, patch, field, message) => {
    const res = await create({ ...valid(), ...patch });
    expect(res.status).toBe(400);
    expect(res.body).toEqual({
      error: { code: 'validation_failed', message: expect.any(String), details: { fields: { [field]: message } } },
    });
  });

  it('reports every invalid field at once', async () => {
    const res = await create({ name: '', stage_id: -1, value_cents: 'lots' });
    expect(Object.keys(res.body.error.details.fields ?? {}).sort()).toEqual([
      'name',
      'owner_id',
      'stage_id',
      'value_cents',
    ]);
  });

  it('rejects a JSON array body', async () => {
    const res = await create([valid()]);
    expect(res.status).toBe(400);
    expect(res.body.error.details).toEqual({ fields: { body: 'must be a JSON object' } });
  });

  it('rejects a top-level JSON scalar (the strict JSON parser refuses it)', async () => {
    const res = await create('deal');
    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('malformed_request');
  });

  it('returns 422 invalid_stage for a stage that does not exist, or belongs to another workspace', async () => {
    for (const stage_id of [987_654_321, fx.stage.b1]) {
      const res = await create({ ...valid(), stage_id });
      expect(res.status).toBe(422);
      expect(res.body).toEqual({
        error: {
          code: 'invalid_stage',
          message: 'The requested stage does not exist in this workspace.',
          details: {},
        },
      });
    }
    const leaked = await fx.sql.query('SELECT 1 FROM opportunities WHERE stage_id = $1', [fx.stage.b1]);
    expect(leaked.rowCount).toBe(0);
  });

  it('rejects a missing workspace header', async () => {
    expect((await create(valid(), null)).body.error.code).toBe('invalid_workspace_header');
  });
});
