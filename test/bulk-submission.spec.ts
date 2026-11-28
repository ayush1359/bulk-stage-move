import { type INestApplication } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { Client } from 'pg';
import { canonicalRequest, parseBulkMoveRequest } from '../src/bulk-moves/bulk-moves.requests';
import { canonicalJson, requestHash } from '../src/bulk-moves/canonical';
import { createDomainFixture, type DomainFixture, httpClient, type HttpResult, startApi } from './api-harness';

/**
 * POST /bulk-moves against real PostgreSQL: the submission transaction (Section 5), idempotency
 * (Section 7, T1/T2), snapshot materialization, zero targets, isolation and failure atomicity.
 */

interface Opp {
  id: number;
  ws: number;
  stage: number;
  owner: number;
  status: string;
  value: number;
  created: Date;
  version: number;
}

const OWNERS = [11, 12, 13];
const STATUSES = ['open', 'won', 'lost', 'abandoned', 'open'];
const DAY = 86_400_000;
const BASE_TIME = Date.UTC(2025, 0, 1);

describe('POST /bulk-moves', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);

    // 30 deals in workspace A spread across stages, owners, statuses, values and dates,
    // inserted interleaved with workspace B so ids are not contiguous per workspace.
    const stagesA = [fx.stage.a1, fx.stage.a2, fx.stage.a3];
    for (let i = 0; i < 30; i += 1) {
      await fx.sql.query(
        `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents, status, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [fx.ws.a, stagesA[i % 3], OWNERS[i % 3], `A${i}`, (i + 1) * 1000, STATUSES[i % 5], new Date(BASE_TIME + i * DAY)],
      );
      if (i % 5 === 0) await fx.addOpportunity(fx.ws.b, fx.stage.b1, `B${i}`);
    }
  });
  afterAll(async () => {
    await app?.close();
    await fx?.close();
  });

  // ---------------------------------------------------------------------------------------------
  const newKey = (): string => `key-${randomUUID()}`;

  function submit(
    body: unknown,
    opts: { key?: string | null; workspace?: number } = {},
    client: ReturnType<typeof httpClient> = request,
  ): Promise<HttpResult> {
    const headers: Record<string, string> = {};
    if (opts.key !== null) headers['idempotency-key'] = opts.key ?? newKey();
    return client('POST', '/bulk-moves', { workspace: opts.workspace ?? fx.ws.a, body, headers });
  }

  async function opportunities(ws: number): Promise<Opp[]> {
    const { rows } = await fx.sql.query<Opp>(
      `SELECT id::int AS id, workspace_id::int AS ws, stage_id::int AS stage, owner_id::int AS owner,
              status, value_cents::int AS value, created_at AS created, version
         FROM opportunities WHERE workspace_id = $1`,
      [ws],
    );
    return rows;
  }

  async function items(jobId: number) {
    const { rows } = await fx.sql.query<{
      seq: number;
      opportunity_id: number;
      expected_version: number;
      from_stage_id: number;
      status: string;
    }>(
      `SELECT seq, opportunity_id::int AS opportunity_id, expected_version, from_stage_id::int AS from_stage_id, status
         FROM bulk_job_items WHERE job_id = $1 ORDER BY seq`,
      [jobId],
    );
    return rows;
  }

  async function job(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  async function jobsForKey(ws: number, key: string): Promise<number> {
    const { rows } = await fx.sql.query<{ n: number }>(
      'SELECT count(*)::int AS n FROM bulk_jobs WHERE workspace_id = $1 AND idempotency_key = $2',
      [ws, key],
    );
    return rows[0]?.n ?? 0;
  }

  /** The expected target set, computed independently of the SQL under test. */
  function expectedTargets(all: Opp[], dest: number, f: Record<string, unknown>): Opp[] {
    const inSet = (list: unknown, v: unknown) => !Array.isArray(list) || list.includes(v);
    return all
      .filter((o) => o.stage !== dest)
      .filter((o) => inSet(f.stage_ids, o.stage) && inSet(f.owner_ids, o.owner) && inSet(f.statuses, o.status))
      .filter((o) => f.value_min_cents === undefined || o.value >= (f.value_min_cents as number))
      .filter((o) => f.value_max_cents === undefined || o.value <= (f.value_max_cents as number))
      .filter((o) => f.created_from === undefined || o.created.getTime() >= Date.parse(f.created_from as string))
      .filter((o) => f.created_to === undefined || o.created.getTime() < Date.parse(f.created_to as string))
      .sort((x, y) => x.stage - y.stage || x.id - y.id);
  }

  const hashFor = (body: unknown): Buffer => requestHash(canonicalRequest(parseBulkMoveRequest(body)));

  // ---------------------------------------------------------------------------------------------
  describe('an accepted submission', () => {
    it('returns 202 with the persisted job, whose complete target set is already durable', async () => {
      const body = { destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.a1, fx.stage.a2] } };
      const before = await opportunities(fx.ws.a);

      const res = await submit(body);

      expect(res.status).toBe(202);
      expect(res.headers.get('idempotent-replayed')).toBeNull();
      const id = res.body.job_id;
      expect(res.body).toEqual({
        job_id: expect.any(Number),
        status: 'queued',
        total_count: 20,
        created_at: expect.any(String),
        links: { self: `/bulk-moves/${id}`, items: `/bulk-moves/${id}/items` },
      });

      const row = await job(id);
      expect(row).toMatchObject({
        workspace_id: String(fx.ws.a),
        dest_stage_id: String(fx.stage.a3),
        status: 'queued',
        total_count: 20,
        moved_count: 0,
        skipped_count: 0,
        failed_count: 0,
        cursor_seq: 0,
        attempts: 0,
        lease_token: null,
        lease_expires_at: null,
        started_at: null,
        finished_at: null,
        filters: { stage_ids: [fx.stage.a1, fx.stage.a2] },
      });
      expect((row.created_at as Date).toISOString()).toBe(res.body.created_at);
      expect((row.request_hash as Buffer).equals(hashFor(body))).toBe(true);

      // Dense seq from 1, ordered by (stage_id, id), each snapshotting version and stage.
      const expected = expectedTargets(before, fx.stage.a3, body.filters);
      expect(await items(id)).toEqual(
        expected.map((o, i) => ({
          seq: i + 1,
          opportunity_id: o.id,
          expected_version: o.version,
          from_stage_id: o.stage,
          status: 'pending',
        })),
      );
    });

    it('stores the filters in canonical form', async () => {
      const res = await submit({
        destination_stage_id: fx.stage.a3,
        filters: { owner_ids: [13, 11], created_from: '2025-01-05T02:00:00+02:00' },
      });
      expect((await job(res.body.job_id)).filters).toEqual({
        owner_ids: [11, 13],
        created_from: '2025-01-05T00:00:00.000Z',
      });
    });

    it('wakes workers with NOTIFY bulk_jobs after commit', async () => {
      const listener = new Client({ connectionString: fx.db.url });
      await listener.connect();
      try {
        const payloads: string[] = [];
        listener.on('notification', (n) => payloads.push(n.payload ?? ''));
        await listener.query('LISTEN bulk_jobs');
        const res = await submit({ destination_stage_id: fx.stage.a3, filters: { owner_ids: [11] } });
        await waitFor(() => payloads.length > 0);
        expect(payloads).toEqual([String(res.body.job_id)]);
      } finally {
        await listener.end();
      }
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('target materialization by filter', () => {
    const F = () => ({ a1: fx.stage.a1, a2: fx.stage.a2, a3: fx.stage.a3 });
    const cutoff = new Date(BASE_TIME + 12 * DAY).toISOString(); // equals deal A12's created_at

    it.each<[string, () => Record<string, unknown>]>([
      ['no filters: the whole workspace minus the destination', () => ({})],
      ['stage_ids (one)', () => ({ stage_ids: [F().a1] })],
      ['stage_ids (two)', () => ({ stage_ids: [F().a2, F().a1] })],
      ['owner_ids', () => ({ owner_ids: [12] })],
      ['statuses', () => ({ statuses: ['won', 'lost'] })],
      ['value_min_cents (inclusive)', () => ({ value_min_cents: 20_000 })],
      ['value_max_cents (inclusive)', () => ({ value_max_cents: 5_000 })],
      ['value range', () => ({ value_min_cents: 7_000, value_max_cents: 15_000 })],
      ['created_from (inclusive)', () => ({ created_from: cutoff })],
      ['created_to (exclusive)', () => ({ created_to: cutoff })],
      ['created range (half-open)', () => ({ created_from: '2025-01-03T00:00:00Z', created_to: cutoff })],
      [
        'all filters combined (AND)',
        () => ({
          stage_ids: [F().a1, F().a2],
          owner_ids: [11, 12],
          statuses: ['open', 'won'],
          value_min_cents: 2_000,
          value_max_cents: 25_000,
          created_from: '2025-01-02T00:00:00Z',
          created_to: '2025-01-28T00:00:00Z',
        }),
      ],
      ['stage_ids including the destination (those deals are excluded)', () => ({ stage_ids: [F().a1, F().a3] })],
    ])('%s', async (_label, filtersOf) => {
      const filters = filtersOf();
      const before = await opportunities(fx.ws.a);
      const expected = expectedTargets(before, fx.stage.a3, filters);
      expect(expected.length).toBeGreaterThan(0); // every case selects something

      const res = await submit({ destination_stage_id: fx.stage.a3, filters });

      expect(res.status).toBe(202);
      expect(res.body.total_count).toBe(expected.length);
      expect((await items(res.body.job_id)).map((i) => i.opportunity_id)).toEqual(expected.map((o) => o.id));
    });

    it('never materializes another workspace’s opportunities', async () => {
      const res = await submit({ destination_stage_id: fx.stage.a3, filters: {} });
      const foreign = new Set((await opportunities(fx.ws.b)).map((o) => o.id));
      const ids = (await items(res.body.job_id)).map((i) => i.opportunity_id);
      expect(ids.length).toBeGreaterThan(0);
      expect(ids.some((id) => foreign.has(id))).toBe(false);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('idempotency', () => {
    const body = () => ({ destination_stage_id: fx.stage.a3, filters: { owner_ids: [11, 12] } });

    it('T1: 10 concurrent identical submissions create exactly one job, items present at every response', async () => {
      for (let round = 0; round < 5; round += 1) {
        const key = newKey();
        const observedItems: number[] = [];
        const responses = await Promise.all(
          Array.from({ length: 10 }, () =>
            submit(body(), { key }).then(async (res) => {
              // Items must already exist when any 202 arrives: nothing is materialized later.
              const { rows } = await fx.sql.query<{ n: number }>(
                'SELECT count(*)::int AS n FROM bulk_job_items WHERE job_id = $1',
                [res.body.job_id],
              );
              observedItems.push(rows[0]?.n ?? -1);
              return res;
            }),
          ),
        );

        expect(responses.map((r) => r.status)).toEqual(Array(10).fill(202));
        const ids = new Set(responses.map((r) => r.body.job_id));
        expect(ids.size).toBe(1);
        const replayed = responses.filter((r) => r.headers.get('idempotent-replayed') === 'true');
        expect(replayed).toHaveLength(9);
        const totals = new Set(responses.map((r) => r.body.total_count));
        expect(totals.size).toBe(1);
        const total = responses[0]!.body.total_count;
        expect(observedItems).toEqual(Array(10).fill(total));

        expect(await jobsForKey(fx.ws.a, key)).toBe(1);
        const { rows } = await fx.sql.query<{ n: number; distinct_opps: number; max_seq: number }>(
          `SELECT count(*)::int AS n, count(DISTINCT opportunity_id)::int AS distinct_opps, max(seq) AS max_seq
             FROM bulk_job_items WHERE job_id = $1`,
          [[...ids][0]],
        );
        expect(rows[0]).toEqual({ n: total, distinct_opps: total, max_seq: total });
      }
    });

    it('T2: same key with a different payload is rejected and the original job is untouched', async () => {
      const key = newKey();
      const original = await submit(body(), { key });
      const jobBefore = await job(original.body.job_id);
      const itemsBefore = await items(original.body.job_id);

      for (const changed of [
        { ...body(), destination_stage_id: fx.stage.a2 }, // different destination
        { ...body(), filters: { owner_ids: [11] } }, // different effective filter
        { ...body(), filters: {} }, // filter removed
      ]) {
        const res = await submit(changed, { key });
        expect(res.status).toBe(422);
        expect(res.body).toEqual({
          error: { code: 'idempotency_key_reused', message: expect.any(String), details: {} },
        });
      }
      expect(await jobsForKey(fx.ws.a, key)).toBe(1);
      expect(await job(original.body.job_id)).toEqual(jobBefore);
      expect(await items(original.body.job_id)).toEqual(itemsBefore);
    });

    it('replays a semantically equivalent payload (key order, array order, equivalent timestamp)', async () => {
      const key = newKey();
      const first = await submit(
        { destination_stage_id: fx.stage.a3, filters: { owner_ids: [11, 12], created_from: '2025-01-02T00:00:00Z' } },
        { key },
      );
      const again = await submit(
        { filters: { created_from: '2025-01-02T01:00:00+01:00', owner_ids: [12, 11] }, destination_stage_id: fx.stage.a3 },
        { key },
      );
      expect(again.status).toBe(202);
      expect(again.headers.get('idempotent-replayed')).toBe('true');
      expect(again.body).toEqual(first.body);
      expect(await jobsForKey(fx.ws.a, key)).toBe(1);
    });

    it('replays with the job’s current state, not the state at submission', async () => {
      const key = newKey();
      const first = await submit(body(), { key });
      // Stand-in for a worker having claimed the job (M4).
      await fx.sql.query(
        `UPDATE bulk_jobs SET status = 'running', lease_token = gen_random_uuid(),
                lease_expires_at = now() + interval '30 seconds', started_at = now() WHERE id = $1`,
        [first.body.job_id],
      );
      try {
        const replay = await submit(body(), { key });
        expect(replay.body).toMatchObject({ job_id: first.body.job_id, status: 'running' });
      } finally {
        await fx.sql.query(
          "UPDATE bulk_jobs SET status = 'queued', lease_token = NULL, lease_expires_at = NULL WHERE id = $1",
          [first.body.job_id],
        );
      }
    });

    it('scopes keys per workspace: the same key in another workspace is a separate job', async () => {
      const key = newKey();
      const a = await submit(body(), { key });
      const b = await submit({ destination_stage_id: fx.stage.b1, filters: {} }, { key, workspace: fx.ws.b });
      expect(a.status).toBe(202);
      expect(b.status).toBe(202);
      expect(b.headers.get('idempotent-replayed')).toBeNull();
      expect(b.body.job_id).not.toBe(a.body.job_id);
    });

    it('creates a new job for a new key, even with an identical payload', async () => {
      const first = await submit(body());
      const second = await submit(body());
      expect(second.headers.get('idempotent-replayed')).toBeNull();
      expect(second.body.job_id).not.toBe(first.body.job_id);
      expect(second.body.total_count).toBe(first.body.total_count);
    });

    it('does not consume the key when validation fails', async () => {
      const key = newKey();
      const rejected = await submit({ destination_stage_id: fx.stage.a3, filters: { statuses: ['nope'] } }, { key });
      expect(rejected.status).toBe(400);
      expect(await jobsForKey(fx.ws.a, key)).toBe(0);
      const accepted = await submit(body(), { key });
      expect(accepted.status).toBe(202);
      expect(accepted.headers.get('idempotent-replayed')).toBeNull();
    });

    it('requires the Idempotency-Key header (checked after the workspace header)', async () => {
      const missing = await submit(body(), { key: null });
      expect(missing.status).toBe(400);
      expect(missing.body.error.code).toBe('missing_idempotency_key');

      const tooLong = await submit(body(), { key: 'k'.repeat(256) });
      expect(tooLong.status).toBe(400);
      expect(tooLong.body.error).toMatchObject({
        code: 'validation_failed',
        details: { fields: { 'Idempotency-Key': 'must be 1 to 255 characters' } },
      });

      const ok = await submit(body(), { key: 'k'.repeat(255) });
      expect(ok.status).toBe(202);

      const noWorkspace = await request('POST', '/bulk-moves', { workspace: null, body: body() });
      expect(noWorkspace.body.error.code).toBe('invalid_workspace_header');
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('zero targets', () => {
    it('commits a completed job with total 0 and no items; a replay returns it', async () => {
      const key = newKey();
      const listener = new Client({ connectionString: fx.db.url });
      await listener.connect();
      const payloads: string[] = [];
      listener.on('notification', (n) => payloads.push(n.payload ?? ''));
      await listener.query('LISTEN bulk_jobs');
      try {
        const zero = { destination_stage_id: fx.stage.a3, filters: { owner_ids: [999] } };
        const res = await submit(zero, { key });

        expect(res.status).toBe(202);
        expect(res.body).toMatchObject({ status: 'completed', total_count: 0 });
        const row = await job(res.body.job_id);
        expect(row).toMatchObject({ status: 'completed', total_count: 0, lease_token: null });
        expect(row.finished_at).toBeInstanceOf(Date);
        expect(await items(res.body.job_id)).toEqual([]);

        const replay = await submit(zero, { key });
        expect(replay.headers.get('idempotent-replayed')).toBe('true');
        expect(replay.body).toEqual(res.body);

        await new Promise((r) => setTimeout(r, 200));
        expect(payloads).toEqual([]); // nothing for workers to do
      } finally {
        await listener.end();
      }
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('workspace isolation', () => {
    it('rejects a destination outside the workspace exactly like a missing one (422 invalid_destination)', async () => {
      const key = newKey();
      const foreign = await submit({ destination_stage_id: fx.stage.b1, filters: {} }, { key });
      const missing = await submit({ destination_stage_id: 987_654_321, filters: {} });
      expect(foreign.status).toBe(422);
      expect(foreign.body).toEqual(missing.body);
      expect(foreign.body.error.code).toBe('invalid_destination');
      expect(await jobsForKey(fx.ws.a, key)).toBe(0);
    });

    it('rejects a source-stage filter outside the workspace exactly like a missing one (422 invalid_stage_filter)', async () => {
      const key = newKey();
      const foreign = await submit({ destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.a1, fx.stage.b1] } }, { key });
      const missing = await submit({ destination_stage_id: fx.stage.a3, filters: { stage_ids: [987_654_321] } });
      expect(foreign.status).toBe(422);
      expect(foreign.body).toEqual(missing.body);
      expect(foreign.body.error.code).toBe('invalid_stage_filter');
      expect(await jobsForKey(fx.ws.a, key)).toBe(0);
      // The key was not consumed.
      expect((await submit({ destination_stage_id: fx.stage.a3, filters: {} }, { key })).status).toBe(202);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('snapshot semantics (D4: the target set is fixed at submission)', () => {
    it('does not add deals created later, nor change items when a target is edited later', async () => {
      const target = await fx.addOpportunity(fx.ws.a, fx.stage.a1, 'snapshot-target');
      const res = await submit({ destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.a1] } });
      const snapshot = await items(res.body.job_id);
      const mine = snapshot.find((i) => i.opportunity_id === target);
      expect(mine).toMatchObject({ expected_version: 1, from_stage_id: fx.stage.a1 });

      await fx.addOpportunity(fx.ws.a, fx.stage.a1, 'created-after');
      const moved = await request('POST', `/opportunities/${target}/move`, {
        workspace: fx.ws.a,
        body: { to_stage_id: fx.stage.a2 },
      });
      expect(moved.body.opportunity.version).toBe(2);

      expect(await items(res.body.job_id)).toEqual(snapshot);
      expect((await job(res.body.job_id)).total_count).toBe(snapshot.length);
    });

    it('sees committed state only: an in-flight edit neither blocks the snapshot nor appears in it', async () => {
      const target = await fx.addOpportunity(fx.ws.a, fx.stage.a1, 'in-flight');
      const editor = new Client({ connectionString: fx.db.url });
      await editor.connect();
      try {
        await editor.query('BEGIN');
        await editor.query(
          'UPDATE opportunities SET version = version + 1, updated_at = now() WHERE workspace_id = $1 AND id = $2',
          [fx.ws.a, target],
        );

        const started = Date.now();
        const res = await submit({ destination_stage_id: fx.stage.a3, filters: { stage_ids: [fx.stage.a1] } });
        expect(res.status).toBe(202);
        expect(Date.now() - started).toBeLessThan(1_500); // readers never wait for writers

        await editor.query('COMMIT');
        const mine = (await items(res.body.job_id)).find((i) => i.opportunity_id === target);
        expect(mine?.expected_version).toBe(1); // the snapshot's committed version, not the edit
      } finally {
        await editor.end();
      }
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('concurrency on one idempotency key (the unique index serializes it)', () => {
    const body = () => ({ destination_stage_id: fx.stage.a3, filters: { owner_ids: [13] } });

    /** Another session holding an uncommitted job row for `key`, as a concurrent submission would. */
    async function holdKey(key: string, hashBody: unknown = body()): Promise<{ holder: Client; jobId: number }> {
      const holder = new Client({ connectionString: fx.db.url });
      await holder.connect();
      await holder.query('BEGIN');
      const { rows } = await holder.query<{ id: string }>(
        `INSERT INTO bulk_jobs (workspace_id, idempotency_key, request_hash, filters, dest_stage_id, total_count)
         VALUES ($1, $2, $3, $4::jsonb, $5, 0) RETURNING id`,
        [fx.ws.a, key, hashFor(hashBody), canonicalJson(canonicalRequest(parseBulkMoveRequest(hashBody)).filters), fx.stage.a3],
      );
      return { holder, jobId: Number(rows[0]?.id) };
    }

    it('waits for the holder; if it never finishes, gives 503 after lock_timeout with nothing written', async () => {
      const key = newKey();
      const { holder, jobId } = await holdKey(key);
      try {
        const started = Date.now();
        const res = await submit(body(), { key });
        expect(Date.now() - started).toBeGreaterThanOrEqual(1_900);
        expect(res.status).toBe(503);
        expect(res.body.error).toEqual({
          code: 'submission_timeout',
          message: expect.stringContaining('nothing was committed'),
          details: { outcome: 'not_committed' },
        });

        await holder.query('COMMIT');
        const retry = await submit(body(), { key });
        expect(retry.status).toBe(202);
        expect(retry.headers.get('idempotent-replayed')).toBe('true');
        expect(retry.body.job_id).toBe(jobId);
      } finally {
        await holder.end();
      }
    });

    it('becomes a replay when the holder commits while it waits', async () => {
      const key = newKey();
      const { holder, jobId } = await holdKey(key);
      try {
        const pending = submit(body(), { key });
        await new Promise((r) => setTimeout(r, 300));
        await holder.query('COMMIT');
        const res = await pending;
        expect(res.status).toBe(202);
        expect(res.headers.get('idempotent-replayed')).toBe('true');
        expect(res.body.job_id).toBe(jobId);
      } finally {
        await holder.end();
      }
    });

    it('proceeds as a new submission when the holder rolls back while it waits', async () => {
      const key = newKey();
      const { holder } = await holdKey(key);
      try {
        const pending = submit(body(), { key });
        await new Promise((r) => setTimeout(r, 300));
        await holder.query('ROLLBACK');
        const res = await pending;
        expect(res.status).toBe(202);
        expect(res.headers.get('idempotent-replayed')).toBeNull();
        expect(await jobsForKey(fx.ws.a, key)).toBe(1);
        expect((await items(res.body.job_id)).length).toBe(res.body.total_count);
      } finally {
        await holder.end();
      }
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('failures leave nothing committed, and the key stays usable', () => {
    const body = () => ({ destination_stage_id: fx.stage.a3, filters: { owner_ids: [12] } });

    async function withSql<T>(setup: string, teardown: string, fn: () => Promise<T>): Promise<T> {
      await fx.sql.query(setup);
      try {
        return await fn();
      } finally {
        await fx.sql.query(teardown);
      }
    }

    it('statement timeout during materialization: 503 not_committed, no job, no items', async () => {
      const slow = await startApi(fx.db.url, { SUBMISSION_STATEMENT_TIMEOUT_MS: '300' });
      const key = newKey();
      try {
        const res = await withSql(
          `CREATE FUNCTION slow_items() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_sleep(2); RETURN NULL; END $$;
           CREATE TRIGGER slow_items BEFORE INSERT ON bulk_job_items
             FOR EACH STATEMENT EXECUTE FUNCTION slow_items();`,
          'DROP TRIGGER slow_items ON bulk_job_items; DROP FUNCTION slow_items();',
          () => submit(body(), { key }, httpClient(slow.base)),
        );
        expect(res.status).toBe(503);
        expect(res.body.error).toMatchObject({ code: 'submission_timeout', details: { outcome: 'not_committed' } });
        expect(await jobsForKey(fx.ws.a, key)).toBe(0);
      } finally {
        await slow.app.close();
      }
      const retry = await submit(body(), { key });
      expect(retry.status).toBe(202);
      expect(retry.headers.get('idempotent-replayed')).toBeNull();
    });

    it('item insertion failure: 500 without internals, the job row rolls back with it', async () => {
      const key = newKey();
      const res = await withSql(
        `CREATE FUNCTION fail_items() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN RAISE EXCEPTION 'injected item failure'; END $$;
         CREATE TRIGGER fail_items BEFORE INSERT ON bulk_job_items
           FOR EACH ROW EXECUTE FUNCTION fail_items();`,
        'DROP TRIGGER fail_items ON bulk_job_items; DROP FUNCTION fail_items();',
        () => submit(body(), { key }),
      );
      expect(res.status).toBe(500);
      expect(res.body).toEqual({
        error: { code: 'internal_error', message: 'An unexpected error occurred.', details: {} },
      });
      expect(await jobsForKey(fx.ws.a, key)).toBe(0);
      expect((await submit(body(), { key })).status).toBe(202);
    });

    it('a COMMIT the server rejects returns no 202, and nothing persists', async () => {
      const key = `fail-at-commit-${randomUUID()}`;
      const res = await withSql(
        `CREATE FUNCTION fail_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF NEW.idempotency_key LIKE 'fail-at-commit-%' THEN RAISE EXCEPTION 'injected commit failure'; END IF;
             RETURN NULL;
           END $$;
         CREATE CONSTRAINT TRIGGER fail_at_commit AFTER INSERT ON bulk_jobs
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_at_commit();`,
        'DROP TRIGGER fail_at_commit ON bulk_jobs; DROP FUNCTION fail_at_commit();',
        () => submit(body(), { key }),
      );
      expect(res.status).toBe(500);
      expect(await jobsForKey(fx.ws.a, key)).toBe(0);
      expect((await submit(body(), { key })).status).toBe(202);
    });

    it('a connection lost during COMMIT reports an unknown outcome; retrying the key resolves it', async () => {
      const key = `kill-at-commit-${randomUUID()}`;
      const res = await withSql(
        `CREATE FUNCTION kill_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF NEW.idempotency_key LIKE 'kill-at-commit-%' THEN PERFORM pg_terminate_backend(pg_backend_pid()); END IF;
             RETURN NULL;
           END $$;
         CREATE CONSTRAINT TRIGGER kill_at_commit AFTER INSERT ON bulk_jobs
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kill_at_commit();`,
        'DROP TRIGGER kill_at_commit ON bulk_jobs; DROP FUNCTION kill_at_commit();',
        () => submit(body(), { key }),
      );
      expect(res.status).toBe(503);
      expect(res.body.error).toMatchObject({ code: 'submission_timeout', details: { outcome: 'unknown' } });
      // Here the session died before the commit record, so the retry creates the job.
      const retry = await submit(body(), { key });
      expect(retry.status).toBe(202);
      expect(await jobsForKey(fx.ws.a, key)).toBe(1);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('submission pool (Section 10 bulkhead)', () => {
    it('queues submissions on its own bounded pool; exhaustion is a quick 503, interactive traffic unaffected', async () => {
      const api = await startApi(fx.db.url, { SUBMISSION_ACQUIRE_TIMEOUT_MS: '300', INSTANCE_ID: 'pool-test' });
      const client = httpClient(api.base);
      const body = () => ({ destination_stage_id: fx.stage.a3, filters: { owner_ids: [11] } });
      await fx.sql.query(`
        CREATE FUNCTION slow_items() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_sleep(1.5); RETURN NULL; END $$;
        CREATE TRIGGER slow_items BEFORE INSERT ON bulk_job_items
          FOR EACH STATEMENT EXECUTE FUNCTION slow_items();`);
      try {
        const busy = [submit(body(), {}, client), submit(body(), {}, client)];
        await new Promise((r) => setTimeout(r, 400));

        // Both submission connections are in use, under their own application_name.
        const { rows } = await fx.sql.query<{ app: string; n: number }>(
          `SELECT application_name AS app, count(*)::int AS n FROM pg_stat_activity
            WHERE datname = current_database() AND application_name LIKE 'bsm-api%:pool-test'
              AND state = 'active' GROUP BY 1`,
        );
        expect(rows).toEqual([{ app: 'bsm-api-submission:pool-test', n: 2 }]);

        const started = Date.now();
        const third = await submit(body(), {}, client);
        expect(third.status).toBe(503);
        expect(third.body.error).toMatchObject({ code: 'submission_timeout', details: { outcome: 'not_committed' } });
        expect(Date.now() - started).toBeLessThan(1_000);

        // The interactive pool is untouched by the saturated submission pool.
        const list = await client('GET', `/stages/${fx.stage.a1}/opportunities?limit=1`, { workspace: fx.ws.a });
        expect(list.status).toBe(200);

        expect((await Promise.all(busy)).map((r) => r.status)).toEqual([202, 202]);
      } finally {
        await fx.sql.query('DROP TRIGGER slow_items ON bulk_job_items; DROP FUNCTION slow_items();');
        await api.app.close();
      }
    });
  });
});

async function waitFor(condition: () => boolean, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error('condition not met in time');
    await new Promise((r) => setTimeout(r, 20));
  }
}
