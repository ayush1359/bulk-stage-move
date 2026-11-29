import { type INestApplication } from '@nestjs/common';
import { type Pool } from 'pg';
import { checkInvariants } from '../benchmark/invariants';
import { chunkStats, jobRow, recoveryChecks, submit, waitForCompletion } from '../benchmark/jobs';
import { type LoadPoint, windowStats } from '../benchmark/load';
import { lastTransitionId, percentile, stageArithmetic, stageCounts, workspaceHashes } from '../benchmark/measure';
import { type LogLine } from '../benchmark/stack';
import { claimJob } from '../src/worker/claim';
import { processNextChunk } from '../src/worker/chunk';
import { createDomainFixture, type DomainFixture, httpClient, startApi } from './api-harness';
import { jobWithDeals, parkActiveJobs, runSlice, workerPool } from './worker-harness';

/**
 * The benchmark harness (M8) fails loudly and measures what it claims: rejected submissions and
 * unfinished jobs throw, latency windows exclude requests outside them, and the database checks
 * catch real discrepancies. Recovery is judged from actual database state after a real crash.
 */
describe('benchmark harness', () => {
  let fx: DomainFixture;
  let app: INestApplication;
  let base: string;
  const pools: Pool[] = [];

  beforeAll(async () => {
    fx = await createDomainFixture();
    const api = await startApi(fx.db.url);
    app = api.app;
    base = api.base;
  });
  afterAll(async () => {
    await Promise.all(pools.map((p) => p.end()));
    await app?.close();
    await fx?.close();
  });
  beforeEach(() => parkActiveJobs(fx.sql));

  describe('failing on unsuccessful requests and incomplete jobs', () => {
    it('submit() returns the job on 202 and throws on anything else', async () => {
      await fx.addOpportunity(fx.ws.a, fx.stage.a1);
      const ok = await submit(base, fx.ws.a, { destination_stage_id: fx.stage.a2, filters: {} }, 'h-ok');
      expect(ok).toMatchObject({ jobId: expect.any(Number), total: expect.any(Number) });
      expect(ok.ms).toBeGreaterThan(0);
      await expect(submit(base, fx.ws.a, { destination_stage_id: fx.stage.b1, filters: {} }, 'h-bad')).rejects.toThrow(
        /submission h-bad failed: 422 .*invalid_destination/,
      );
      await expect(submit(base, 99_999, { destination_stage_id: fx.stage.a2, filters: {} }, 'h-ws')).rejects.toThrow(/failed: 404/);
    });

    it('waitForCompletion() throws when no worker finishes the job in time', async () => {
      const { jobId } = await jobWithDeals(fx, httpClient(base), 3);
      await expect(waitForCompletion(fx.sql, jobId, 300)).rejects.toThrow(`timed out after 300 ms waiting for job ${jobId} to complete`);
    });

    it('waitForCompletion() throws when the job fails, and returns it once completed', async () => {
      const failing = await jobWithDeals(fx, httpClient(base), 3);
      await fx.sql.query("UPDATE bulk_jobs SET status = 'failed', finished_at = now(), lease_token = NULL WHERE id = $1", [failing.jobId]);
      await expect(waitForCompletion(fx.sql, failing.jobId, 5_000)).rejects.toThrow(`job ${failing.jobId} failed (moved 0 of 3)`);

      const done = await jobWithDeals(fx, httpClient(base), 3);
      await runSlice(fx.db.url, 'harness');
      expect(await waitForCompletion(fx.sql, done.jobId, 5_000)).toMatchObject({ status: 'completed', moved_count: 3 });
      await expect(jobRow(fx.sql, 987_654)).rejects.toThrow('job 987654 does not exist');
    });
  });

  describe('measurement', () => {
    it('windowStats() counts only requests inside the execution window', () => {
      const points: LoadPoint[] = [];
      for (let i = 0; i < 100; i++) {
        points.push({ metric: 'lat_w1_all', at: 1_000 + i * 10, value: i + 1 }, { metric: i % 2 ? 'lat_w1_list' : 'lat_w1_move', at: 1_000 + i * 10, value: i + 1 });
        points.push({ metric: i === 50 ? 'n_w1_503_busy_retry' : 'n_w1_2xx', at: 1_000 + i * 10, value: 1 });
      }
      points.push({ metric: 'lat_w1_all', at: 100, value: 9_999 }, { metric: 'n_w1_2xx', at: 100, value: 1 }); // before the window
      const w = windowStats(points, 'w1', 1_000, 1_990);
      expect(w).toMatchObject({ requests: 100, p50: 50, p95: 95, p99: 99, max: 100, error_rate: 0.01, outcomes: { '2xx': 99, '503_busy_retry': 1, '4xx': 0, '5xx_other': 0, timeout_or_network: 0 } });
      expect(windowStats(points, 'w1', 0, 5_000).max).toBe(9_999);
      expect(percentile([], 50)).toBeNull();
    });

    it('chunkStats() reads one job’s chunks, retries and yields from worker log lines', () => {
      const line = (msg: string, extra: Record<string, unknown>): LogLine => ({ time: '2026-11-29T00:00:00.000Z', msg, jobId: 7, ...extra });
      const logs: LogLine[] = [
        line('job claimed', {}),
        { ...line('chunk committed', { ms: 40, moved: 500, skipped: 0, failed: 0 }), time: '2026-11-29T00:00:01.000Z' },
        { ...line('chunk committed', { ms: 60, moved: 499, skipped: 1, failed: 0 }), time: '2026-11-29T00:00:02.000Z' },
        line('job retry scheduled', { code: '55P03' }),
        line('job yielded', { reason: 'time_slice' }),
        line('chunk rolled back; retrying it in process', {}),
        { ...line('chunk committed', { ms: 999, moved: 1, skipped: 0, failed: 0 }), jobId: 8 }, // another job
      ];
      expect(chunkStats(logs, 7)).toEqual({
        chunks: 2,
        rows: 1_000,
        ms: { p50: 40, p95: 60, max: 60 },
        firstCommitAt: '2026-11-29T00:00:01.000Z',
        lastCommitAt: '2026-11-29T00:00:02.000Z',
        retries: { '55P03': 1, '57014': 0 },
        inProcessRetries: 1,
        yields: { time_slice: 1 },
        claims: 1,
      });
    });

    it('stage arithmetic catches a stage change without a transition; workspace hashes catch any write', async () => {
      const deal = await fx.addOpportunity(fx.ws.b, fx.stage.b1);
      const counts = await stageCounts(fx.sql);
      const since = await lastTransitionId(fx.sql);
      const hashes = await workspaceHashes(fx.sql);
      await fx.sql.query('BEGIN');
      try {
        await fx.sql.query('UPDATE opportunities SET stage_id = $2, version = version + 1 WHERE id = $1', [deal, fx.stage.b2]);
        expect(await stageArithmetic(fx.sql, counts, since)).toEqual([
          expect.objectContaining({ stage: String(fx.stage.b1), net_transitions: 0 }),
          expect.objectContaining({ stage: String(fx.stage.b2), net_transitions: 0 }),
        ]);
        const after = await workspaceHashes(fx.sql);
        expect(after['Workspace B']).not.toBe(hashes['Workspace B']);
        expect(after['Workspace A']).toBe(hashes['Workspace A']);
        // With its transition, the arithmetic balances.
        await fx.sql.query(
          `INSERT INTO stage_transitions (workspace_id, opportunity_id, from_stage_id, to_stage_id, source) VALUES ($1, $2, $3, $4, 'manual')`,
          [fx.ws.b, deal, fx.stage.b1, fx.stage.b2],
        );
        expect(await stageArithmetic(fx.sql, counts, since)).toEqual([]);
      } finally {
        await fx.sql.query('ROLLBACK');
      }
    });
  });

  describe('recovery verdict from real database state', () => {
    it('a backend killed mid-chunk, a reclaim and completion: invariants hold and the SIGKILL checks pass', async () => {
      const { jobId } = await jobWithDeals(fx, httpClient(base), 12);
      const counts = await stageCounts(fx.sql);
      const since = await lastTransitionId(fx.sql);
      const poolA = workerPool(fx.db.url, 'rec-A');
      pools.push(poolA);
      const lease = (await claimJob(poolA, 'rec-A', 30_000))!;
      await processNextChunk(poolA, lease, { chunkSize: 4, leaseTtlMs: 30_000 });
      const atSignal = await jobRow(fx.sql, jobId);
      // The second chunk's backend dies before COMMIT: PostgreSQL rolls it back.
      await expect(
        processNextChunk(poolA, lease, { chunkSize: 4, leaseTtlMs: 30_000 }, {
          beforeCommit: async ({ backendPid }) => void (await fx.sql.query('SELECT pg_terminate_backend($1, 5000)', [backendPid])),
        }),
      ).rejects.toThrow();
      const afterSessionEnded = await jobRow(fx.sql, jobId);
      await fx.sql.query("UPDATE bulk_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [jobId]);
      await runSlice(fx.db.url, 'rec-B', { chunkSize: 4 });
      const final = await waitForCompletion(fx.sql, jobId, 5_000);

      const checks = recoveryChecks('SIGKILL', { atSignal, afterSessionEnded, reclaimed: afterSessionEnded, final, stopYields: 0 });
      expect(checks).toEqual({
        committed_progress_kept: true,
        resumed_from_committed_state: true,
        attempts_as_documented: true,
        sigterm_yielded_after_its_chunk: null,
        completed_with_every_item_processed: true,
      });
      expect(afterSessionEnded.moved_count).toBe(4); // the killed chunk left nothing
      expect(await checkInvariants(fx.sql, [jobId])).toEqual([]);
      expect(await stageArithmetic(fx.sql, counts, since)).toEqual([]);
      // The same states judged as a SIGTERM fail: a yield must not count an attempt.
      expect(recoveryChecks('SIGTERM', { atSignal, afterSessionEnded, reclaimed: afterSessionEnded, final, stopYields: 0 })).toMatchObject({
        attempts_as_documented: false,
        sigterm_yielded_after_its_chunk: false,
      });
    });

    it('an incomplete job fails the verdict', async () => {
      const { jobId } = await jobWithDeals(fx, httpClient(base), 3);
      const row = await jobRow(fx.sql, jobId);
      expect(recoveryChecks('SIGTERM', { atSignal: row, afterSessionEnded: row, reclaimed: row, final: row, stopYields: 1 })).toMatchObject({
        completed_with_every_item_processed: false,
      });
    });
  });
});
