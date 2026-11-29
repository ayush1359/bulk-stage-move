import { type INestApplication } from '@nestjs/common';
import { type Client, type Pool } from 'pg';
import { claimJob, type ClaimedJob } from '../src/worker/claim';
import { type ChunkSettings, processNextChunk } from '../src/worker/chunk';
import { failJob, requeueForRetry, yieldJob } from '../src/worker/lease';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { ALL_TRUE, gate, invariants, jobWithDeals, parkActiveJobs, runSlice, submitJob, workerPool } from './worker-harness';

interface Progress {
  job_id: number;
  status: string;
  health: string;
  destination_stage_id: number;
  total: number;
  moved: number;
  skipped: number;
  failed: number;
  pending: number;
  percent_complete: number;
  rate_per_sec: number | null;
  attempts: number;
  created_at: string;
  started_at: string | null;
  last_progress_at: string | null;
  lease_expires_at: string | null;
  next_attempt_at: string | null;
  finished_at: string | null;
  last_error: { code: string | null; category: string | null; message: string | null } | null;
  blocked_by_job_id: number | null;
}

interface Item {
  seq: number;
  opportunity_id: number;
  status: string;
  reason: string | null;
  processed_at: string | null;
}
interface ItemsPage {
  data: Item[];
  next_cursor: number | null;
}
interface ErrorBody {
  error: { code: string; details: { fields?: Record<string, string> } };
}

const SETTINGS: ChunkSettings = { chunkSize: 500, leaseTtlMs: 30_000 };
const PROGRESS_KEYS = [
  'job_id', 'status', 'health', 'destination_stage_id', 'total', 'moved', 'skipped', 'failed', 'pending',
  'percent_complete', 'rate_per_sec', 'attempts', 'created_at', 'started_at', 'last_progress_at',
  'lease_expires_at', 'next_attempt_at', 'finished_at', 'last_error', 'blocked_by_job_id',
].sort();

/**
 * M7: GET /bulk-moves/:job_id (progress + derived health) and GET /bulk-moves/:job_id/items,
 * through the real API against a real PostgreSQL. Every response is checked against the
 * committed rows it must come from.
 */
describe('job progress, health and items (API)', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let request: ReturnType<typeof httpClient>;
  const pools: Pool[] = [];
  const clients: Client[] = [];
  let positionB = 100;

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    request = httpClient(api.base);
  });
  afterAll(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => undefined)));
    await Promise.all(pools.map((p) => p.end()));
    await app?.close();
    await fx?.close();
  });
  beforeEach(() => parkActiveJobs(fx.sql));

  function poolFor(worker: string): Pool {
    const pool = workerPool(fx.db.url, worker);
    pools.push(pool);
    return pool;
  }

  async function claim(pool: Pool, jobId: number): Promise<ClaimedJob> {
    const claimed = await claimJob(pool, 'w', SETTINGS.leaseTtlMs);
    expect(claimed?.jobId).toBe(jobId);
    return claimed!;
  }

  /** GET progress; asserts 200, the exact key set, and that the counters match the committed items. */
  async function progress(jobId: number, workspace = fx.ws.a): Promise<Progress> {
    const res = await request<Progress>('GET', `/bulk-moves/${jobId}`, { workspace });
    expect(res.status).toBe(200);
    expect(Object.keys(res.body).sort()).toEqual(PROGRESS_KEYS);
    const p = res.body;
    expect(p.total).toBe(p.moved + p.skipped + p.failed + p.pending);
    const { rows } = await fx.sql.query<Record<string, number>>(
      `SELECT count(*) FILTER (WHERE status = 'moved')::int AS moved, count(*) FILTER (WHERE status = 'skipped')::int AS skipped,
              count(*) FILTER (WHERE status = 'failed')::int AS failed, count(*) FILTER (WHERE status = 'pending')::int AS pending
         FROM bulk_job_items WHERE job_id = $1`,
      [jobId],
    );
    expect({ moved: p.moved, skipped: p.skipped, failed: p.failed, pending: p.pending }).toEqual(rows[0]);
    return p;
  }

  async function jobInB(count: number): Promise<number> {
    const { rows } = await fx.sql.query<{ id: number }>(
      "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'B source', $2) RETURNING id::int AS id",
      [fx.ws.b, positionB++],
    );
    await fx.sql.query(
      `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
       SELECT $1, $2, 1, 'b deal ' || g, g FROM generate_series(1, $3) g`,
      [fx.ws.b, rows[0]!.id, count],
    );
    return (await submitJob(request, fx.ws.b, { destination_stage_id: fx.stage.b2, filters: { stage_ids: [rows[0]!.id] } })).jobId;
  }

  const setJob = (jobId: number, assignments: string) =>
    fx.sql.query(`UPDATE bulk_jobs SET ${assignments} WHERE id = $1`, [jobId]);

  // ---------------------------------------------------------------------------------------------
  describe('progress through a job’s life', () => {
    it('a new job: queued, waiting, nothing processed', async () => {
      const { jobId } = await jobWithDeals(fx, request, 10);
      const p = await progress(jobId);
      expect(p).toMatchObject({
        job_id: jobId,
        status: 'queued',
        health: 'waiting',
        destination_stage_id: fx.stage.a2,
        total: 10,
        moved: 0,
        skipped: 0,
        failed: 0,
        pending: 10,
        percent_complete: 0,
        rate_per_sec: null,
        attempts: 0,
        started_at: null,
        last_progress_at: null,
        lease_expires_at: null,
        next_attempt_at: null,
        finished_at: null,
        last_error: null,
        blocked_by_job_id: null,
      });
      expect(new Date(p.created_at).toISOString()).toBe(p.created_at); // ISO-8601 UTC
    });

    it('a zero-target job: completed at submission, 100%', async () => {
      const { rows } = await fx.sql.query<{ id: number }>(
        "INSERT INTO stages (workspace_id, name, position) VALUES ($1, 'Empty', 900) RETURNING id::int AS id",
        [fx.ws.a],
      );
      const { jobId, total } = await submitJob(request, fx.ws.a, { destination_stage_id: fx.stage.a2, filters: { stage_ids: [rows[0]!.id] } });
      expect(total).toBe(0);
      expect(await progress(jobId)).toMatchObject({
        status: 'completed',
        health: 'completed',
        total: 0,
        pending: 0,
        percent_complete: 100,
        rate_per_sec: null,
        lease_expires_at: null,
      });
      expect((await progress(jobId)).finished_at).not.toBeNull();
    });

    it('running: before the first chunk, between chunks, and after completion', async () => {
      const { jobId } = await jobWithDeals(fx, request, 10);
      const pool = poolFor('life');
      const lease = await claim(pool, jobId);

      const claimed = await progress(jobId);
      expect(claimed).toMatchObject({ status: 'running', health: 'progressing', moved: 0, pending: 10, last_progress_at: null });
      expect(claimed.started_at).not.toBeNull();
      expect(claimed.lease_expires_at).not.toBeNull();

      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 4 });
      const first = await progress(jobId);
      expect(first).toMatchObject({ status: 'running', health: 'progressing', moved: 4, pending: 6, percent_complete: 40 });
      expect(first.last_progress_at).not.toBeNull();

      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 4 });
      expect(await progress(jobId)).toMatchObject({ moved: 8, pending: 2, percent_complete: 80 });

      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 4 });
      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 4 });
      const done = await progress(jobId);
      expect(done).toMatchObject({ status: 'completed', health: 'completed', moved: 10, pending: 0, percent_complete: 100, lease_expires_at: null });
      expect(done.finished_at).not.toBeNull();
      expect(done.rate_per_sec).toBeGreaterThan(0);
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('a read never waits for a chunk in flight, and sees only committed counters', async () => {
      const { jobId } = await jobWithDeals(fx, request, 6);
      const pool = poolFor('inflight');
      const lease = await claim(pool, jobId);
      const atCommit = gate();
      const release = gate();
      // The chunk holds the job row (its fence UPDATE) and every target row until COMMIT.
      const chunk = processNextChunk(pool, lease, SETTINGS, {
        beforeCommit: async () => {
          atCommit.open();
          await release.opened;
        },
      });
      await atCommit.opened;

      const started = Date.now();
      const during = await progress(jobId);
      const page = await request<ItemsPage>('GET', `/bulk-moves/${jobId}/items`, { workspace: fx.ws.a });
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(during).toMatchObject({ status: 'running', moved: 0, pending: 6 }); // uncommitted moves are invisible
      expect(page.body.data.map((i) => i.status)).toEqual(Array(6).fill('pending'));

      release.open();
      await chunk;
      expect(await progress(jobId)).toMatchObject({ moved: 6, pending: 0 });
    });

    it('a partially processed failed job reports exactly its committed work', async () => {
      const { jobId } = await jobWithDeals(fx, request, 10);
      const pool = poolFor('partial');
      const lease = await claim(pool, jobId);
      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 4 });
      expect(await failJob(pool, lease, { message: 'boom', code: 'P0001', category: 'unknown', chunk_size: 4 }, { countAttempt: true })).toBe(true);

      expect(await progress(jobId)).toMatchObject({
        status: 'failed',
        health: 'failed',
        moved: 4,
        pending: 6,
        percent_complete: 40,
        attempts: 1,
        lease_expires_at: null,
        next_attempt_at: null,
        last_error: { code: 'P0001', category: 'unknown', message: 'boom' },
      });
      expect(await invariants(fx.sql, jobId)).toEqual(ALL_TRUE);
    });

    it('a job with moved, skipped and failed items', async () => {
      const { jobId, deals } = await jobWithDeals(fx, request, 6);
      const [, marked, edited, deleted] = deals as [number, number, number, number];
      await fx.sql.query('UPDATE opportunities SET version = version + 1 WHERE id = $1', [edited]);
      await fx.sql.query('DELETE FROM opportunities WHERE id = $1', [deleted]);
      await fx.sql.query(`CREATE FUNCTION reject_marked() RETURNS trigger LANGUAGE plpgsql AS $$
                            BEGIN IF NEW.id = ${marked} AND NEW.stage_id <> OLD.stage_id THEN
                              RAISE EXCEPTION 'marked' USING ERRCODE = 'check_violation'; END IF; RETURN NEW; END $$`);
      await fx.sql.query('CREATE TRIGGER reject_marked BEFORE UPDATE ON opportunities FOR EACH ROW EXECUTE FUNCTION reject_marked()');
      try {
        await runSlice(fx.db.url, 'mixed');
      } finally {
        await fx.sql.query('DROP TRIGGER reject_marked ON opportunities; DROP FUNCTION reject_marked()');
      }
      expect(await progress(jobId)).toMatchObject({
        status: 'completed',
        health: 'completed',
        total: 6,
        moved: 3,
        skipped: 2,
        failed: 1,
        pending: 0,
        percent_complete: 100,
        last_error: null,
      });
    });

    it('after a retry is scheduled: retrying with next_attempt_at, also once it is due; a later yield is waiting', async () => {
      const { jobId } = await jobWithDeals(fx, request, 10);
      const pool = poolFor('retry');
      const lease = await claim(pool, jobId);
      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 4 });
      const error = { message: 'canceling statement due to lock timeout', code: '55P03', category: 'contention', chunk_size: 4 };
      expect(await requeueForRetry(pool, lease, error, 60_000)).toBe(true);

      const scheduled = await progress(jobId);
      const { rows } = await fx.sql.query<{ available_at: Date }>('SELECT available_at FROM bulk_jobs WHERE id = $1', [jobId]);
      expect(scheduled).toMatchObject({
        status: 'queued',
        health: 'retrying',
        attempts: 1,
        moved: 4,
        pending: 6,
        lease_expires_at: null,
        next_attempt_at: rows[0]!.available_at.toISOString(),
        last_error: { code: '55P03', category: 'contention', message: error.message },
      });

      await setJob(jobId, "available_at = now() - interval '1 second'");
      const due = await progress(jobId);
      expect(due.health).toBe('retrying'); // due, not yet claimed: still a pending retry
      expect(new Date(due.next_attempt_at!).getTime()).toBeLessThan(new Date(scheduled.next_attempt_at!).getTime());

      // The retry runs: a chunk commits (clearing last_error), then the job yields.
      const second = await claim(poolFor('retry-2'), jobId);
      await processNextChunk(pool, second, { ...SETTINGS, chunkSize: 4 });
      expect(await yieldJob(pool, second)).toBe(true);
      expect(await progress(jobId)).toMatchObject({ status: 'queued', health: 'waiting', last_error: null, next_attempt_at: null, attempts: 1, moved: 8 });
    });

    it('a yield before any chunk of the retry committed still reports retrying (the failure is unresolved)', async () => {
      const { jobId } = await jobWithDeals(fx, request, 4);
      const pool = poolFor('retry-yield');
      const lease = await claim(pool, jobId);
      await requeueForRetry(pool, lease, { message: 'x', code: '40001', category: 'transaction_conflict', chunk_size: 500 }, 250);
      await setJob(jobId, 'available_at = now()');
      const again = await claim(pool, jobId);
      expect(await yieldJob(pool, again)).toBe(true);
      expect(await progress(jobId)).toMatchObject({ status: 'queued', health: 'retrying', last_error: { code: '40001' } });
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('health from real rows (Section 9 precedence)', () => {
    it('waiting behind the running job of its workspace names it; another workspace’s job does not block', async () => {
      const first = await jobWithDeals(fx, request, 4);
      const second = await jobWithDeals(fx, request, 4);
      const pool = poolFor('blocker');
      const lease = await claim(pool, first.jobId);
      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 2 }); // the blocker progresses
      const inB = await jobInB(3);

      expect(await progress(second.jobId)).toMatchObject({ status: 'queued', health: 'waiting', blocked_by_job_id: first.jobId });
      expect(await progress(inB, fx.ws.b)).toMatchObject({ status: 'queued', health: 'waiting', blocked_by_job_id: null });
      expect(await progress(first.jobId)).toMatchObject({ status: 'running', health: 'progressing', blocked_by_job_id: null });

      // An hour in line behind a healthy job is still waiting, not stuck.
      await setJob(second.jobId, "created_at = now() - interval '1 hour'");
      expect(await progress(second.jobId)).toMatchObject({ health: 'waiting', blocked_by_job_id: first.jobId });

      // The blocker's worker died (lease expired): the blocker is stalled, and the waiter is stuck.
      await setJob(first.jobId, "lease_expires_at = now() - interval '1 second'");
      expect(await progress(first.jobId)).toMatchObject({ health: 'stalled' });
      expect(await progress(second.jobId)).toMatchObject({ health: 'stuck', blocked_by_job_id: first.jobId });

      // The blocker renews but has committed nothing for 10 minutes: stuck, and so is the waiter.
      await setJob(first.jobId, "lease_expires_at = now() + interval '30 seconds', last_progress_at = now() - interval '10 minutes'");
      expect(await progress(first.jobId)).toMatchObject({ health: 'stuck' });
      expect(await progress(second.jobId)).toMatchObject({ health: 'stuck' });
    });

    it('stuck: a queued job no worker has taken for over 5 minutes', async () => {
      const { jobId } = await jobWithDeals(fx, request, 2);
      await setJob(jobId, "created_at = now() - interval '6 minutes'");
      expect(await progress(jobId)).toMatchObject({ status: 'queued', health: 'stuck', blocked_by_job_id: null });
      await setJob(jobId, "created_at = now() - interval '4 minutes'");
      expect(await progress(jobId)).toMatchObject({ health: 'waiting' });
    });

    it('stalled before stuck; progressing for a running job with a live lease and stale progress', async () => {
      const { jobId } = await jobWithDeals(fx, request, 4);
      const pool = poolFor('stalled');
      const lease = await claim(pool, jobId);
      await processNextChunk(pool, lease, { ...SETTINGS, chunkSize: 2 });
      await setJob(jobId, "last_progress_at = now() - interval '2 minutes'");
      expect(await progress(jobId)).toMatchObject({ health: 'progressing' });
      await setJob(jobId, "lease_expires_at = now() - interval '1 second', last_progress_at = now() - interval '20 minutes'");
      expect(await progress(jobId)).toMatchObject({ status: 'running', health: 'stalled' });
    });

    it('judges time by the database clock (now() read with the row)', async () => {
      const { jobId } = await jobWithDeals(fx, request, 2);
      // 299 s ago by the database's clock is not yet stuck, whatever the API host's clock says.
      await setJob(jobId, "created_at = now() - interval '299 seconds'");
      expect((await progress(jobId)).health).toBe('waiting');
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('GET /bulk-moves/:job_id/items', () => {
    let big: { jobId: number; deals: number[] };
    const skippedDeals: number[] = [];
    let failedDeal = 0;

    beforeAll(async () => {
      await parkActiveJobs(fx.sql); // so the slice below claims exactly this job
      big = await jobWithDeals(fx, request, 1_200);
      // Outcomes of every kind: 3 edited after the snapshot, 2 deleted, 1 rejected by a constraint.
      skippedDeals.push(big.deals[10]!, big.deals[600]!, big.deals[1_199]!);
      await fx.sql.query('UPDATE opportunities SET version = version + 1 WHERE id = ANY($1)', [skippedDeals.slice(0, 3)]);
      await fx.sql.query('DELETE FROM opportunities WHERE id = ANY($1)', [[big.deals[20], big.deals[700]]]);
      skippedDeals.push(big.deals[20]!, big.deals[700]!);
      failedDeal = big.deals[999]!;
      await fx.sql.query(`CREATE FUNCTION reject_one() RETURNS trigger LANGUAGE plpgsql AS $$
                            BEGIN IF NEW.id = ${failedDeal} AND NEW.stage_id <> OLD.stage_id THEN
                              RAISE EXCEPTION 'rejected' USING ERRCODE = 'check_violation'; END IF; RETURN NEW; END $$`);
      await fx.sql.query('CREATE TRIGGER reject_one BEFORE UPDATE ON opportunities FOR EACH ROW EXECUTE FUNCTION reject_one()');
      try {
        await runSlice(fx.db.url, 'items');
      } finally {
        await fx.sql.query('DROP TRIGGER reject_one ON opportunities; DROP FUNCTION reject_one()');
      }
    }, 30_000);

    const items = (jobId: number, query = '', workspace = fx.ws.a) =>
      request<ItemsPage & ErrorBody>('GET', `/bulk-moves/${jobId}/items${query}`, { workspace });

    async function walk(jobId: number, params: string): Promise<{ pages: number[]; items: Item[] }> {
      const pages: number[] = [];
      const all: Item[] = [];
      let cursor: number | null = null;
      do {
        const sep: string = params ? '&' : '';
        const res = await items(jobId, `?${params}${cursor === null ? '' : `${sep}after_seq=${cursor}`}`);
        expect(res.status).toBe(200);
        pages.push(res.body.data.length);
        all.push(...res.body.data);
        cursor = res.body.next_cursor;
        if (cursor !== null) expect(cursor).toBe(res.body.data.at(-1)?.seq);
      } while (cursor !== null);
      return { pages, items: all };
    }

    it('the job completed with every kind of outcome', async () => {
      expect(await progress(big.jobId)).toMatchObject({ status: 'completed', moved: 1_194, skipped: 5, failed: 1 });
    });

    it('first page: default limit 100, in seq order, with the documented fields', async () => {
      const res = await items(big.jobId);
      expect(res.status).toBe(200);
      expect(Object.keys(res.body).sort()).toEqual(['data', 'next_cursor']);
      expect(res.body.data).toHaveLength(100);
      expect(res.body.data.map((i) => i.seq)).toEqual(Array.from({ length: 100 }, (_, k) => k + 1));
      expect(res.body.next_cursor).toBe(100);
      expect(res.body.data[0]).toEqual({
        seq: 1,
        opportunity_id: big.deals[0],
        status: 'moved',
        reason: null,
        processed_at: expect.any(String),
      });
    });

    it('walks all 1,200 items in pages of 500 with no duplicate and no gap', async () => {
      const { pages, items: all } = await walk(big.jobId, 'limit=500');
      expect(pages).toEqual([500, 500, 200]);
      expect(all.map((i) => i.seq)).toEqual(Array.from({ length: 1_200 }, (_, k) => k + 1));
      expect(all.map((i) => i.opportunity_id)).toEqual(big.deals);
    });

    it('a page that ends exactly at the last item has no next cursor', async () => {
      const res = await items(big.jobId, '?after_seq=700&limit=500');
      expect(res.body.data).toHaveLength(500);
      expect(res.body.next_cursor).toBeNull();
    });

    it('filters by status: skipped with reasons, failed with the SQLSTATE, moved across pages', async () => {
      const skipped = await walk(big.jobId, 'status=skipped&limit=2');
      expect(skipped.pages).toEqual([2, 2, 1]);
      expect(skipped.items.map((i) => [i.opportunity_id, i.reason])).toEqual(
        [...skippedDeals]
          .sort((x, y) => x - y)
          .map((id) => [id, [big.deals[20], big.deals[700]].includes(id) ? 'not_found' : 'modified_since_snapshot']),
      );
      const failed = await walk(big.jobId, 'status=failed');
      expect(failed.items).toEqual([expect.objectContaining({ opportunity_id: failedDeal, status: 'failed', reason: '23514' })]);
      const moved = await walk(big.jobId, 'status=moved&limit=500');
      expect(moved.items).toHaveLength(1_194);
      expect(new Set(moved.items.map((i) => i.seq)).size).toBe(1_194);
      expect(moved.items.every((i) => i.status === 'moved' && i.reason === null && i.processed_at !== null)).toBe(true);
    });

    it('pending items of an unprocessed job; empty results', async () => {
      const { jobId } = await jobWithDeals(fx, request, 3);
      const pending = await items(jobId, '?status=pending');
      expect(pending.body.data.map((i) => [i.status, i.reason, i.processed_at])).toEqual(Array(3).fill(['pending', null, null]));
      expect(await items(jobId, '?status=moved')).toMatchObject({ status: 200, body: { data: [], next_cursor: null } });
      expect(await items(big.jobId, '?after_seq=1200')).toMatchObject({ status: 200, body: { data: [], next_cursor: null } });
    });

    it('is served by the (job_id, seq) primary key in order: no sort (as the stage listing test checks)', async () => {
      // On a near-empty test table a sequential scan is cheapest, so (like stage-listing.spec.ts)
      // the plan is taken with sequential and bitmap scans disabled: if the index could not deliver
      // seq order, a Sort node would appear.
      await fx.sql.query('BEGIN');
      try {
        await fx.sql.query('SET LOCAL enable_seqscan = off');
        await fx.sql.query('SET LOCAL enable_bitmapscan = off');
        for (const status of [null, 'skipped']) {
          const { rows } = await fx.sql.query<{ 'QUERY PLAN': string }>(
            `EXPLAIN SELECT seq, opportunity_id, status, reason, processed_at FROM bulk_job_items
              WHERE job_id = $1 AND seq > $2 AND ($3::text IS NULL OR status = $3) ORDER BY seq LIMIT $4`,
            [big.jobId, 0, status, 501],
          );
          const plan = rows.map((r) => r['QUERY PLAN']).join('\n');
          expect(plan).toMatch(/Index Scan using bulk_job_items_pkey/);
          expect(plan).not.toMatch(/Sort/);
        }
      } finally {
        await fx.sql.query('ROLLBACK');
      }
    });

    it.each([
      ['?limit=0', 'limit'],
      ['?limit=501', 'limit'],
      ['?limit=abc', 'limit'],
      ['?limit=1.5', 'limit'],
      ['?after_seq=0', 'after_seq'],
      ['?after_seq=-1', 'after_seq'],
      ['?after_seq=x', 'after_seq'],
      ['?status=done', 'status'],
      ['?status=MOVED', 'status'],
      ['?offset=10', 'offset'],
    ])('400 validation_failed for %s', async (query, field) => {
      const res = await items(big.jobId, query);
      expect(res.status).toBe(400);
      expect(res.body.error.code).toBe('validation_failed');
      expect(Object.keys(res.body.error.details.fields ?? {})).toEqual([field]);
    });

    it('limit 1 and limit 500 are accepted', async () => {
      expect((await items(big.jobId, '?limit=1')).body.data).toHaveLength(1);
      expect((await items(big.jobId, '?limit=500')).body.data).toHaveLength(500);
    });
  });

  // ---------------------------------------------------------------------------------------------
  describe('workspace isolation and errors', () => {
    it('another workspace’s job is 404 job_not_found on both endpoints; so is a job that does not exist', async () => {
      const inB = await jobInB(2);
      for (const path of [`/bulk-moves/${inB}`, `/bulk-moves/${inB}/items`, '/bulk-moves/999999', '/bulk-moves/999999/items']) {
        const res = await request<ErrorBody>('GET', path, { workspace: fx.ws.a });
        expect(res.status).toBe(404);
        expect(res.body.error.code).toBe('job_not_found');
      }
      expect((await request('GET', `/bulk-moves/${inB}`, { workspace: fx.ws.b })).status).toBe(200);
    });

    it('400 for a malformed job id; the workspace header rules apply', async () => {
      const bad = await request<ErrorBody>('GET', '/bulk-moves/abc', { workspace: fx.ws.a });
      expect(bad.status).toBe(400);
      expect(bad.body.error.details.fields).toEqual({ job_id: 'must be a positive integer' });
      expect((await request<ErrorBody>('GET', '/bulk-moves/0/items', { workspace: fx.ws.a })).status).toBe(400);
      expect((await request<ErrorBody>('GET', '/bulk-moves/1', { workspace: null })).body.error.code).toBe('invalid_workspace_header');
      expect((await request<ErrorBody>('GET', '/bulk-moves/1', { workspace: 99_999 })).body.error.code).toBe('workspace_not_found');
    });
  });
});
