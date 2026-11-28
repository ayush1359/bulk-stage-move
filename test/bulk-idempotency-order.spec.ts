import { type INestApplication } from '@nestjs/common';
import { createDomainFixture, type DomainFixture, httpClient, type HttpResult, startApi } from './api-harness';

/**
 * Idempotency is decided before any validation that depends on mutable state (Section 7):
 * an existing key is judged only by its request hash. Stage changes after the original
 * submission cannot turn a valid replay into an error, and a reused key with a different
 * payload is idempotency_key_reused even when that payload would also fail validation.
 */

async function boot(): Promise<{ fx: DomainFixture; app: INestApplication; request: ReturnType<typeof httpClient> }> {
  const fx = await createDomainFixture();
  const api = await startApi(fx.db.url);
  return { fx, app: api.app, request: httpClient(api.base) };
}

function submitter(request: ReturnType<typeof httpClient>, workspace: number) {
  return (body: unknown, key: string): Promise<HttpResult> =>
    request('POST', '/bulk-moves', { workspace, body, headers: { 'idempotency-key': key } });
}

async function jobsForKey(fx: DomainFixture, key: string): Promise<number> {
  const { rows } = await fx.sql.query<{ n: number }>(
    'SELECT count(*)::int AS n FROM bulk_jobs WHERE idempotency_key = $1',
    [key],
  );
  return rows[0]?.n ?? 0;
}

describe('idempotency precedes stage validation', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let submit: ReturnType<typeof submitter>;

  beforeAll(async () => {
    const b = await boot();
    ({ fx, app } = b);
    submit = submitter(b.request, b.fx.ws.a);
  });
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  it('replays an accepted request after its source stage stopped existing', async () => {
    // A stage of its own, so removing it cannot disturb other cases.
    const { rows } = await fx.sql.query<{ id: string }>(
      "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'Doomed', 10) RETURNING id",
      [fx.ws.a],
    );
    const doomed = Number(rows[0]?.id);
    await fx.addOpportunity(fx.ws.a, doomed, 'in doomed stage');
    const body = { destination_stage_id: fx.stage.a3, filters: { stage_ids: [doomed] } };

    const original = await submit(body, 'source-stage-gone');
    expect(original.status).toBe(202);
    expect(original.body.total_count).toBe(1);

    // Schema-permitted change (no API for it): move the deal out, then delete the stage. Nothing
    // references it any more: item rows keep from_stage_id without a foreign key, by design.
    await fx.sql.query(
      'UPDATE opportunities SET stage_id = $2, version = version + 1 WHERE workspace_id = $1 AND stage_id = $3',
      [fx.ws.a, fx.stage.a1, doomed],
    );
    expect((await fx.sql.query('DELETE FROM stages WHERE id = $1', [doomed])).rowCount).toBe(1);

    // A new request naming that stage is now invalid...
    const fresh = await submit(body, 'source-stage-gone-new-key');
    expect(fresh.status).toBe(422);
    expect(fresh.body.error.code).toBe('invalid_stage_filter');
    expect(await jobsForKey(fx, 'source-stage-gone-new-key')).toBe(0);

    // ...but the replay of the accepted one returns its job.
    const replay = await submit(body, 'source-stage-gone');
    expect(replay.status).toBe(202);
    expect(replay.headers.get('idempotent-replayed')).toBe('true');
    expect(replay.body).toEqual(original.body);
  });

  it.each<[string, () => { destination_stage_id: number; filters: Record<string, unknown> }]>([
    ['a destination in another workspace', () => ({ destination_stage_id: fx.stage.b1, filters: {} })],
    ['a destination that does not exist', () => ({ destination_stage_id: 987_654_321, filters: {} })],
    ['a source stage in another workspace', () => ({ destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.b1] } })],
  ])('answers a reused key with %s as idempotency_key_reused, not a stage error', async (_label, changed) => {
    const key = `reused-${_label}`;
    const original = await submit({ destination_stage_id: fx.stage.a3, filters: {} }, key);
    expect(original.status).toBe(202);

    const res = await submit(changed(), key);
    expect(res.status).toBe(422);
    expect(res.body.error.code).toBe('idempotency_key_reused');
    expect(await jobsForKey(fx, key)).toBe(1);
  });

  it('still validates a new request: a foreign or missing destination is 422 and leaves the key unused', async () => {
    for (const destination_stage_id of [fx.stage.b1, 987_654_321]) {
      const key = `bad-destination-${destination_stage_id}`;
      const res = await submit({ destination_stage_id, filters: {} }, key);
      expect(res.status).toBe(422);
      expect(res.body.error).toEqual({
        code: 'invalid_destination',
        message: 'The destination stage does not exist in this workspace.',
        details: {},
      });
      expect(await jobsForKey(fx, key)).toBe(0);

      const retry = await submit({ destination_stage_id: fx.stage.a3, filters: {} }, key);
      expect(retry.status).toBe(202);
      expect(retry.headers.get('idempotent-replayed')).toBeNull();
    }
  });

  it('still validates a new request: a foreign source stage is 422 with no job or items left', async () => {
    const key = 'bad-source-stage';
    const res = await submit({ destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.a1, fx.stage.b1] } }, key);
    expect(res.status).toBe(422);
    expect(res.body.error.code).toBe('invalid_stage_filter');
    expect(await jobsForKey(fx, key)).toBe(0);
  });
});

describe('idempotency precedes destination validation (simulated)', () => {
  // The schema forbids removing a stage that is a job's destination (the composite FK from
  // bulk_jobs protects it). To simulate a destination that stopped existing, this scratch
  // database alone drops that FK. No migration or production schema is changed.
  let fx: DomainFixture;
  let app: INestApplication;
  let submit: ReturnType<typeof submitter>;

  beforeAll(async () => {
    const b = await boot();
    ({ fx, app } = b);
    submit = submitter(b.request, b.fx.ws.a);
  });
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  it('replays an accepted request after its destination stage stopped existing', async () => {
    await fx.addOpportunity(fx.ws.a, fx.stage.a1, 'target');
    const body = { destination_stage_id: fx.stage.a3, filters: {} };
    const original = await submit(body, 'destination-gone');
    expect(original.status).toBe(202);

    await fx.sql.query('ALTER TABLE bulk_jobs DROP CONSTRAINT bulk_jobs_workspace_id_dest_stage_id_fkey');
    expect((await fx.sql.query('DELETE FROM stages WHERE id = $1', [fx.stage.a3])).rowCount).toBe(1);

    const replay = await submit(body, 'destination-gone');
    expect(replay.status).toBe(202);
    expect(replay.headers.get('idempotent-replayed')).toBe('true');
    expect(replay.body).toEqual(original.body);
  });
});
