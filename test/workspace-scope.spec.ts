import { type INestApplication } from '@nestjs/common';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';

/**
 * X-Workspace-Id is the only source of tenancy. Another workspace's resources must be
 * indistinguishable from missing ones (404, never 403), and errors use one envelope.
 */
describe('workspace scoping and error envelope', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  let oppA: number;
  let oppB: number;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
    oppA = await fx.addOpportunity(fx.ws.a, fx.stage.a1, 'A deal');
    oppB = await fx.addOpportunity(fx.ws.b, fx.stage.b1, 'B deal');
  });
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  const endpoints = (): [string, 'GET' | 'POST', string, unknown][] => [
    ['create', 'POST', '/opportunities', { name: 'x', stage_id: fx.stage.a1, owner_id: 1, value_cents: 0 }],
    ['move', 'POST', `/opportunities/${oppA}/move`, { to_stage_id: fx.stage.a2 }],
    ['list', 'GET', `/stages/${fx.stage.a1}/opportunities`, undefined],
  ];

  describe.each(['create', 'move', 'list'])('%s', (name) => {
    const target = (): [string, 'GET' | 'POST', string, unknown] =>
      endpoints().find(([n]) => n === name)!;

    it.each([
      ['missing', null],
      ['empty', ''],
      ['zero', '0'],
      ['negative', '-1'],
      ['decimal', '1.5'],
      ['non-numeric', 'abc'],
      ['leading zero', '01'],
      ['signed', '+1'],
      ['exponent', '1e3'],
      ['hex', '0x1'],
      ['beyond the safe integer range', '9007199254740993'],
      ['repeated (comma-joined by Node)', '1, 2'],
    ])('rejects a %s X-Workspace-Id with 400 invalid_workspace_header', async (_label, workspace) => {
      const [, method, path, body] = target();
      const res = await request(method, path, { workspace, body });
      expect(res.status).toBe(400);
      expect(res.body).toEqual({
        error: { code: 'invalid_workspace_header', message: expect.any(String), details: {} },
      });
    });

    it('rejects an unknown workspace with 404 workspace_not_found', async () => {
      const [, method, path, body] = target();
      const res = await request(method, path, { workspace: 999_999, body });
      expect(res.status).toBe(404);
      expect(res.body.error.code).toBe('workspace_not_found');
    });
  });

  it('checks the header before the body: a bad header wins over a bad body', async () => {
    const res = await request('POST', '/opportunities', { workspace: 'x', body: { nonsense: true } });
    expect(res.body.error.code).toBe('invalid_workspace_header');
  });

  describe('cross-workspace isolation', () => {
    it("treats another workspace's opportunity exactly like a missing one (404)", async () => {
      const foreign = await request('POST', `/opportunities/${oppB}/move`, {
        workspace: fx.ws.a,
        body: { to_stage_id: fx.stage.a2 },
      });
      const missing = await request('POST', '/opportunities/987654321/move', {
        workspace: fx.ws.a,
        body: { to_stage_id: fx.stage.a2 },
      });
      expect(foreign.status).toBe(404);
      expect(foreign.body).toEqual(missing.body);
    });

    it("treats another workspace's stage exactly like a missing one", async () => {
      const foreignList = await request('GET', `/stages/${fx.stage.b1}/opportunities`, { workspace: fx.ws.a });
      const missingList = await request('GET', '/stages/987654321/opportunities', { workspace: fx.ws.a });
      expect(foreignList.status).toBe(404);
      expect(foreignList.body).toEqual(missingList.body);

      const foreignCreate = await request('POST', '/opportunities', {
        workspace: fx.ws.a,
        body: { name: 'x', stage_id: fx.stage.b1, owner_id: 1, value_cents: 0 },
      });
      expect(foreignCreate.status).toBe(422);
      expect(foreignCreate.body.error.code).toBe('invalid_stage');
    });

    it('never moves or reveals the other workspace’s rows', async () => {
      const before = await fx.sql.query('SELECT stage_id, version FROM opportunities WHERE id = $1', [oppB]);
      await request('POST', `/opportunities/${oppB}/move`, { workspace: fx.ws.a, body: { to_stage_id: fx.stage.a2 } });
      const after = await fx.sql.query('SELECT stage_id, version FROM opportunities WHERE id = $1', [oppB]);
      expect(after.rows).toEqual(before.rows);
      const transitions = await fx.sql.query('SELECT 1 FROM stage_transitions WHERE opportunity_id = $1', [oppB]);
      expect(transitions.rowCount).toBe(0);
    });

    it('ignores any workspace_id in the body: the header is the only tenant source', async () => {
      const res = await request('POST', '/opportunities', {
        workspace: fx.ws.a,
        body: { name: 'x', stage_id: fx.stage.a1, owner_id: 1, value_cents: 0, workspace_id: fx.ws.b },
      });
      expect(res.status).toBe(400);
      expect(res.body.error.details).toEqual({ fields: { workspace_id: 'is not an allowed field' } });
    });
  });

  describe('error envelope', () => {
    it('wraps unknown routes', async () => {
      const res = await request('GET', '/nope', { workspace: fx.ws.a });
      expect(res.status).toBe(404);
      expect(res.body).toEqual({ error: { code: 'not_found', message: expect.any(String), details: {} } });
    });

    it.each([
      ['a malformed JSON body', 'POST', '/opportunities', '{"name": '],
      ['a bad %-encoding in the URL', 'GET', '/stages/%E0%A4%A/opportunities', undefined],
    ] as const)('wraps %s as 400 malformed_request without echoing parser internals', async (_l, method, path, rawBody) => {
      const res = await request(method, path, { workspace: fx.ws.a, rawBody });
      expect(res.status).toBe(400);
      expect(res.body).toEqual({
        error: { code: 'malformed_request', message: 'The request body or URL could not be parsed.', details: {} },
      });
    });

    it('wraps an oversized body as 413 payload_too_large', async () => {
      const res = await request('POST', '/opportunities', {
        workspace: fx.ws.a,
        body: { name: 'x'.repeat(200_000) },
      });
      expect(res.status).toBe(413);
      expect(res.body.error.code).toBe('payload_too_large');
    });

    it('leaves the health endpoints unguarded and unchanged', async () => {
      expect((await request('GET', '/health')).body).toEqual({ status: 'ok' });
      expect((await request('GET', '/health/ready')).body).toEqual({ status: 'ok', checks: { database: 'up' } });
    });
  });
});
