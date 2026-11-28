import { type INestApplication } from '@nestjs/common';
import { type Pool } from 'pg';
import { withTransaction } from '../src/database/database';
import { claimJob, type ClaimedJob } from '../src/worker/claim';
import { applyChunk, type ChunkSettings, fetchPendingItems, processNextChunk } from '../src/worker/chunk';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { ALL_TRUE, invariants, parkActiveJobs, runToCompletion, submitJob, workerPool } from './worker-harness';

const SETTINGS: ChunkSettings = { chunkSize: 500, leaseTtlMs: 30_000 };

/**
 * The chunk transaction (Section 6) against real PostgreSQL: CAS moves, bulk transitions, item
 * outcomes, counters and cursor commit together; ownership is fenced; completion is a full check.
 */
describe('chunk transaction', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  let pool: Pool;
  /** Each test moves deals out of its own source stage so tests do not see each other's work. */
  let nextStagePosition = 10;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
    pool = workerPool(fx.db.url, 'chunk-test');
  });
  afterAll(async () => {
    await pool?.end();
    await app?.close();
    await fx?.close();
  });
  beforeEach(() => parkActiveJobs(fx.sql));

  /** A fresh source stage in workspace A holding `count` deals, and a job moving them to a2. */
  async function jobWithDeals(count: number): Promise<{ jobId: number; source: number; deals: number[] }> {
    const { rows } = await fx.sql.query<{ id: string }>(
      "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'Source', $2) RETURNING id",
      [fx.ws.a, nextStagePosition++],
    );
    const source = Number(rows[0]?.id);
    const deals = await fx.sql.query<{ id: number }>(
      `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
       SELECT $1, $2, 1, 'deal ' || g, g FROM generate_series(1, $3) g RETURNING id::int AS id`,
      [fx.ws.a, source, count],
    );
    const { jobId, total } = await submitJob(request, fx.ws.a, {
      destination_stage_id: fx.stage.a2,
      filters: { stage_ids: [source] },
    });
    expect(total).toBe(count);
    return { jobId, source, deals: deals.rows.map((r) => r.id).sort((x, y) => x - y) };
  }

  async function job(jobId: number): Promise<Record<string, unknown>> {
    const { rows } = await fx.sql.query<Record<string, unknown>>('SELECT * FROM bulk_jobs WHERE id = $1', [jobId]);
    return rows[0] ?? {};
  }

  async function itemOutcomes(jobId: number): Promise<Record<string, number>> {
    const { rows } = await fx.sql.query<{ outcome: string; n: number }>(
      `SELECT status || coalesce(':' || reason, '') AS outcome, count(*)::int AS n
         FROM bulk_job_items WHERE job_id = $1 GROUP BY 1`,
      [jobId],
    );
    return Object.fromEntries(rows.map((r) => [r.outcome, r.n]));
  }

  async function deals(ids: number[]): Promise<{ id: number; stage: number; version: number }[]> {
    const { rows } = await fx.sql.query<{ id: number; stage: number; version: number }>(
      'SELECT id::int AS id, stage_id::int AS stage, version FROM opportunities WHERE id = ANY($1) ORDER BY id',
      [ids],
    );
    return rows;
  }

  async function bulkTransitions(jobId: number) {
    const { rows } = await fx.sql.query<{ opp: number; from: number; to: number; source: string; ws: number }>(
      `SELECT opportunity_id::int AS opp, from_stage_id::int AS "from", to_stage_id::int AS "to", source,
              workspace_id::int AS ws
         FROM stage_transitions WHERE bulk_job_id = $1 ORDER BY opportunity_id`,
      [jobId],
    );
    return rows;
  }

  async function claimOnly(jobId: number): Promise<ClaimedJob> {
    const claimed = await claimJob(pool, 'chunk-test', SETTINGS.leaseTtlMs);
    expect(claimed?.jobId).toBe(jobId);
    return claimed!;
  }

  // ---------------------------------------------------------------------------------------------
  it('moves every deal of a small job in one chunk, then completes it', async () => {
    const { jobId, source, deals: ids } = await jobWithDeals(20);

    const { results } = await runToCompletion(pool, 'chunk-test', SETTINGS);

    expect(results).toEqual([
      { kind: 'progressed', outcome: { moved: 20, skipped: 0, firstSeq: 1, lastSeq: 20 } },
      { kind: 'completed' },
    ]);
    expect(await deals(ids)).toEqual(ids.map((id) => ({ id, stage: fx.stage.a2, version: 2 })));
    expect(await bulkTransitions(jobId)).toEqual(
      ids.map((opp) => ({ opp, from: source, to: fx.stage.a2, source: 'bulk', ws: fx.ws.a })),
    );
    expect(await itemOutcomes(jobId)).toEqual({ moved: 20 });
    expect(await job(jobId)).toMatchObject({
      status: 'completed',
      moved_count: 20,
      skipped_count: 0,
      failed_count: 0,
      cursor_seq: 20,
      lease_token: null,
      lease_expires_at: null,
      finished_at: expect.any(Date),
      last_progress_at: expect.any(Date),
    });
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
  });

  it('processes a job larger than one chunk in sequence: 500, 500, 200', async () => {
    const { jobId, deals: ids } = await jobWithDeals(1_200);

    const { results } = await runToCompletion(pool, 'chunk-test', SETTINGS);

    expect(results).toEqual([
      { kind: 'progressed', outcome: { moved: 500, skipped: 0, firstSeq: 1, lastSeq: 500 } },
      { kind: 'progressed', outcome: { moved: 500, skipped: 0, firstSeq: 501, lastSeq: 1000 } },
      { kind: 'progressed', outcome: { moved: 200, skipped: 0, firstSeq: 1001, lastSeq: 1200 } },
      { kind: 'completed' },
    ]);
    expect((await deals(ids)).every((d) => d.stage === fx.stage.a2 && d.version === 2)).toBe(true);
    expect(await job(jobId)).toMatchObject({ status: 'completed', moved_count: 1_200, cursor_seq: 1_200 });
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
  });

  it('commits progress per chunk: after one chunk, exactly its items, transitions and counters exist', async () => {
    const { jobId } = await jobWithDeals(30);
    const lease = await claimOnly(jobId);

    const first = await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 12 });

    expect(first).toEqual({ kind: 'progressed', outcome: { moved: 12, skipped: 0, firstSeq: 1, lastSeq: 12 } });
    expect(await itemOutcomes(jobId)).toEqual({ moved: 12, pending: 18 });
    expect((await bulkTransitions(jobId)).length).toBe(12);
    expect(await job(jobId)).toMatchObject({ status: 'running', moved_count: 12, cursor_seq: 12 });
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
  });

  it('manual edits win: deals changed since the snapshot are skipped and keep their manual state', async () => {
    const { jobId, deals: ids } = await jobWithDeals(6);
    const [movedByUser, editedInPlace, ...untouched] = ids;
    // After the snapshot: one deal moved by a user (version + stage change), one bumped in place.
    const manual = await request('POST', `/opportunities/${movedByUser}/move`, {
      workspace: fx.ws.a,
      body: { to_stage_id: fx.stage.a3 },
    });
    expect(manual.status).toBe(200);
    await fx.sql.query('UPDATE opportunities SET version = version + 1 WHERE id = $1', [editedInPlace]);
    const editedBefore = await deals([editedInPlace!]);

    await runToCompletion(pool, 'chunk-test', SETTINGS);

    expect(await itemOutcomes(jobId)).toEqual({ moved: 4, 'skipped:modified_since_snapshot': 2 });
    expect(await deals([movedByUser!])).toEqual([{ id: movedByUser, stage: fx.stage.a3, version: 2 }]);
    expect(await deals([editedInPlace!])).toEqual(editedBefore);
    expect((await bulkTransitions(jobId)).map((t) => t.opp)).toEqual(untouched);
    expect(await job(jobId)).toMatchObject({ status: 'completed', moved_count: 4, skipped_count: 2 });
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
  });

  it('skips a deal deleted after the snapshot with reason not_found', async () => {
    const { jobId, deals: ids } = await jobWithDeals(3);
    await fx.sql.query('DELETE FROM opportunities WHERE id = $1', [ids[1]]);

    await runToCompletion(pool, 'chunk-test', SETTINGS);

    expect(await itemOutcomes(jobId)).toEqual({ moved: 2, 'skipped:not_found': 1 });
    expect(await job(jobId)).toMatchObject({ status: 'completed', moved_count: 2, skipped_count: 1 });
    expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
  });

  it('writes nothing when the lease was taken over or the job is no longer running (fence, I11)', async () => {
    const { jobId, deals: ids } = await jobWithDeals(5);
    const lease = await claimOnly(jobId);
    const before = await deals(ids);

    await fx.sql.query('UPDATE bulk_jobs SET lease_token = gen_random_uuid() WHERE id = $1', [jobId]);
    expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'lease_lost' });

    await fx.sql.query(
      `UPDATE bulk_jobs SET status = 'failed', finished_at = now(), lease_token = NULL, lease_expires_at = NULL
        WHERE id = $1`,
      [jobId],
    );
    expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'lease_lost' });

    expect(await deals(ids)).toEqual(before);
    expect(await itemOutcomes(jobId)).toEqual({ pending: 5 });
    expect(await bulkTransitions(jobId)).toEqual([]);
    expect(await job(jobId)).toMatchObject({ moved_count: 0, skipped_count: 0, cursor_seq: 0 });
  });

  it('renews the lease at the start of every chunk', async () => {
    const { jobId } = await jobWithDeals(4);
    const lease = await claimOnly(jobId);
    await fx.sql.query("UPDATE bulk_jobs SET lease_expires_at = now() + interval '2 seconds' WHERE id = $1", [jobId]);

    await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 2 });

    const expires = (await job(jobId)).lease_expires_at as Date;
    expect(expires.getTime()).toBeGreaterThan(Date.now() + 20_000);
  });

  it('is all-or-nothing: a failure mid-chunk leaves no move, transition, outcome, counter or lease renewal', async () => {
    const { jobId, deals: ids } = await jobWithDeals(5);
    const lease = await claimOnly(jobId);
    const jobBefore = await job(jobId);
    const dealsBefore = await deals(ids);
    await fx.sql.query(`
      CREATE FUNCTION fail_bulk_transition() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected transition failure'; END $$;
      CREATE TRIGGER fail_bulk_transition BEFORE INSERT ON stage_transitions
        FOR EACH ROW EXECUTE FUNCTION fail_bulk_transition();`);
    try {
      await expect(processNextChunk(pool, lease, SETTINGS)).rejects.toThrow('injected transition failure');
    } finally {
      await fx.sql.query(
        'DROP TRIGGER fail_bulk_transition ON stage_transitions; DROP FUNCTION fail_bulk_transition();',
      );
    }
    expect(await deals(ids)).toEqual(dealsBefore); // the CAS update rolled back too
    expect(await itemOutcomes(jobId)).toEqual({ pending: 5 });
    expect(await job(jobId)).toEqual(jobBefore); // counters, cursor and lease_expires_at unchanged

    // The pooled connection is usable again and the same lease continues normally.
    expect((await processNextChunk(pool, lease, SETTINGS)).kind).toBe('progressed');
  });

  // ---------------------------------------------------------------------------------------------
  describe('T8: exactly one transition per successful bulk move', () => {
    it('applying the same chunk twice (fence bypassed) moves and records each deal once', async () => {
      const { jobId, deals: ids } = await jobWithDeals(8);
      const lease = await claimOnly(jobId);
      const fenced = { ...lease, cursorSeq: 0 };

      // Test-controlled transactions run steps (c)-(f) directly, without the fence.
      const items = await withTransaction(pool, (tx) => fetchPendingItems(tx, fenced, 500));
      const first = await withTransaction(pool, (tx) => applyChunk(tx, fenced, items));
      const second = await withTransaction(pool, (tx) => applyChunk(tx, fenced, items));

      expect(first).toMatchObject({ moved: 8, skipped: 0 });
      expect(second).toMatchObject({ moved: 0, skipped: 0 }); // CAS and the pending guard reject it all
      expect((await deals(ids)).every((d) => d.version === 2 && d.stage === fx.stage.a2)).toBe(true);
      expect((await bulkTransitions(jobId)).length).toBe(8);
      expect(await job(jobId)).toMatchObject({ moved_count: 8, skipped_count: 0 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('a pre-existing bulk transition for a pending deal rolls the whole chunk back (inserted != moved)', async () => {
      // Resolved conflict (Section 6 vs. T8 wording): the assertion stands. Such a row cannot arise
      // legitimately, so the chunk refuses to commit rather than absorb it.
      const { jobId, source, deals: ids } = await jobWithDeals(4);
      const lease = await claimOnly(jobId);
      const target = ids[2]!;
      await fx.sql.query(
        `INSERT INTO stage_transitions (workspace_id, opportunity_id, from_stage_id, to_stage_id, source, bulk_job_id)
         VALUES ($1, $2, $3, $4, 'bulk', $5)`,
        [fx.ws.a, target, source, fx.stage.a2, jobId],
      );
      const before = await deals(ids);

      await expect(processNextChunk(pool, lease, SETTINGS)).rejects.toThrow(
        `job ${jobId}: moved 4 opportunities but inserted 3 transitions`,
      );

      // st_bulk_once kept it at one transition for that deal; nothing from the chunk committed.
      const transitions = await bulkTransitions(jobId);
      expect(transitions).toEqual([{ opp: target, from: source, to: fx.stage.a2, source: 'bulk', ws: fx.ws.a }]);
      expect(await deals(ids)).toEqual(before);
      expect(await itemOutcomes(jobId)).toEqual({ pending: 4 });
      // Counters equal committed outcomes: no move was committed.
      expect(await job(jobId)).toMatchObject({ moved_count: 0, skipped_count: 0, cursor_seq: 0, status: 'running' });
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('T9: progress accounting and completion', () => {
    it('holds every invariant after each chunk of a mixed job (moved, modified, deleted)', async () => {
      const { jobId, deals: ids } = await jobWithDeals(40);
      await fx.sql.query('UPDATE opportunities SET version = version + 1 WHERE id = ANY($1)', [ids.slice(0, 5)]);
      await fx.sql.query('DELETE FROM opportunities WHERE id = ANY($1)', [ids.slice(5, 8)]);
      const lease = await claimOnly(jobId);

      for (;;) {
        const result = await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 7 });
        expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
        if (result.kind === 'completed') break;
        expect(result.kind).toBe('progressed');
      }
      expect(await itemOutcomes(jobId)).toEqual({
        moved: 32,
        'skipped:modified_since_snapshot': 5,
        'skipped:not_found': 3,
      });
      expect(await job(jobId)).toMatchObject({ status: 'completed', moved_count: 32, skipped_count: 3 + 5 });
    });

    it('does not trust the cursor: pending items behind it trigger a rescan, never a completion', async () => {
      const { jobId } = await jobWithDeals(10);
      const lease = await claimOnly(jobId);
      // Simulate a cursor that ran ahead of the real progress.
      await fx.sql.query('UPDATE bulk_jobs SET cursor_seq = 10 WHERE id = $1', [jobId]);

      expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'rescan' });
      expect(await job(jobId)).toMatchObject({ status: 'running', cursor_seq: 0 });

      expect(await processNextChunk(pool, lease, SETTINGS)).toMatchObject({ kind: 'progressed' });
      expect(await processNextChunk(pool, lease, SETTINGS)).toEqual({ kind: 'completed' });
      expect(await itemOutcomes(jobId)).toEqual({ moved: 10 });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('the completed-job CHECK rejects completion while items are still pending', async () => {
      const { jobId } = await jobWithDeals(3);
      await expect(
        fx.sql.query(
          `UPDATE bulk_jobs SET status = 'completed', finished_at = now(), lease_token = NULL, lease_expires_at = NULL
            WHERE id = $1`,
          [jobId],
        ),
      ).rejects.toMatchObject({ code: '23514', constraint: 'bulk_jobs_completed_accounted_check' });
    });
  });
});
