import { Client } from 'pg';
import { assertBenchDatabase, recreateFromTemplate } from '../benchmark/bench-db';
import {
  type DatasetReport,
  describeDataset,
  FULL_DATASET,
  generateDataset,
  loadIds,
  withW1Size,
  stageName,
  verifyDataset,
} from '../benchmark/dataset';
import { runMigrations } from '../src/migrations/runner';
import { adminUrl, createScratchDb, REPO_MIGRATIONS, type ScratchDb, withClient } from './helpers';

/**
 * The benchmark dataset generator (M8) with W1 at 20,000 rows (W2–W6 at full size), through the
 * same code path as the 500k seed:
 * deterministic, shaped as specified, interleaved, and confined to its workspaces.
 */
describe('benchmark dataset', () => {
  const SPEC = withW1Size(20_000); // 37,500 rows in all
  const dbs: ScratchDb[] = [];
  let first: DatasetReport;

  async function generated(seed?: number): Promise<{ db: ScratchDb; report: DatasetReport }> {
    const db = await createScratchDb();
    dbs.push(db);
    const report = await withClient(db.url, async (c) => {
      await runMigrations(c, REPO_MIGRATIONS);
      await generateDataset(c, SPEC, seed);
      return describeDataset(c);
    });
    return { db, report };
  }

  beforeAll(async () => {
    first = (await generated()).report;
  }, 60_000);
  afterAll(async () => {
    await Promise.all(dbs.map((d) => d.drop()));
  });

  it('matches its specification: counts, stage shares, owners, statuses, timeline, values', () => {
    expect(verifyDataset(first, SPEC)).toEqual([]);
    expect(first.workspaces.map((w) => [w.name, w.opportunities, w.stages.length])).toEqual(
      SPEC.map((s) => [s.name, s.opportunities, s.stageWeights.length]),
    );
    const w1 = first.workspaces.find((w) => w.name === 'W1')!;
    // Skewed: stage 1 largest, stage 12 smallest, every stage populated.
    expect(w1.stages[0]).toBe(Math.max(...w1.stages));
    expect(w1.stages[11]).toBe(Math.min(...w1.stages));
    expect(w1.owners).toBeGreaterThan(40);
    expect(Object.keys(w1.statuses).sort()).toEqual(['abandoned', 'lost', 'open', 'won']);
    expect(w1.statuses.open! / w1.opportunities).toBeCloseTo(0.6, 1);
  });

  it('is deterministic: the same seed gives byte-identical rows, ids included; another seed does not', async () => {
    const again = await generated();
    expect(again.report.fingerprint).toBe(first.fingerprint);
    expect(again.report).toEqual(first);
    const other = await generated(1);
    expect(other.report.fingerprint).not.toBe(first.fingerprint);
  }, 60_000);

  it('interleaves the workspaces’ ids and weights creation toward recent months', async () => {
    // 17,500 small-tenant rows spread through W1's 20,000: nearly every one starts and ends a run.
    expect(first.workspaceSwitches).toBeGreaterThan(20_000);
    await withClient(dbs[0]!.url, async (c) => {
      const { rows } = await c.query<{ older: number; recent: number }>(
        `SELECT count(*) FILTER (WHERE created_at < '2025-11-01')::int AS older,
                count(*) FILTER (WHERE created_at >= '2026-05-01')::int AS recent FROM opportunities`,
      );
      expect(rows[0]!.recent).toBeGreaterThan(rows[0]!.older * 2); // the last 6 months vs the first 6
      // ids follow creation time across all tenants.
      const order = await c.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM (SELECT created_at < lag(created_at) OVER (ORDER BY id) AS back FROM opportunities) x WHERE back`,
      );
      expect(order.rows[0]!.n).toBe(0);
    });
  });

  it('keeps every row inside its workspace and finds ids by name, never by assumption', async () => {
    expect(first.crossWorkspaceStageRefs).toBe(0);
    await withClient(dbs[0]!.url, async (c) => {
      const ids = await loadIds(c);
      expect(Object.keys(ids.workspaces).sort()).toEqual(['W1', 'W2', 'W3', 'W4', 'W5', 'W6']);
      expect(ids.workspaces.W1).not.toBe(1); // the shuffled creation order: W4 was created first
      const { rows } = await c.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM opportunities o JOIN workspaces w ON w.id = o.workspace_id
           JOIN stages s ON s.id = o.stage_id
          WHERE s.name NOT LIKE w.name || ' S%' OR o.name NOT LIKE w.name || ' deal %'
             OR o.owner_id NOT BETWEEN $1 AND $2`,
        [0, 10_000],
      );
      expect(rows[0]!.n).toBe(0);
      const owners = await c.query<{ name: string; lo: number; hi: number }>(
        `SELECT w.name, min(o.owner_id)::int AS lo, max(o.owner_id)::int AS hi FROM opportunities o
           JOIN workspaces w ON w.id = o.workspace_id GROUP BY w.name ORDER BY w.name`,
      );
      for (const row of owners.rows) {
        const spec = FULL_DATASET.find((s) => s.name === row.name)!;
        expect(row.lo).toBeGreaterThan(spec.ownerBase);
        expect(row.hi).toBeLessThanOrEqual(spec.ownerBase + spec.owners);
      }
      expect(stageName('W1', 3)).toBe('W1 S03');
    });
  });

  it('reports a mismatch when the data does not match the specification', () => {
    const tampered: DatasetReport = {
      ...first,
      workspaces: first.workspaces.map((w) => (w.name === 'W2' ? { ...w, opportunities: w.opportunities - 1 } : w)),
      w1DuplicateCreatedAt: 3,
    };
    expect(verifyDataset(tampered, SPEC)).toEqual([
      `W2: ${SPEC[1]!.opportunities - 1} opportunities, expected ${SPEC[1]!.opportunities}`,
      'W1 has 3 duplicated created_at values',
    ]);
  });

  describe('destructive operations only touch benchmark databases', () => {
    it.each(['bulk_stage_move', 'postgres', 'bsm_benchmark', 'bsm_bench;drop', 'BSM_BENCH'])('refuses "%s"', (name) => {
      expect(() => assertBenchDatabase(name)).toThrow(/refusing to modify/);
    });

    it.each(['bsm_bench', 'bsm_bench_template', 'bsm_bench_test_1'])('accepts "%s"', (name) => {
      expect(() => assertBenchDatabase(name)).not.toThrow();
    });

    it('recreates the run database from the template, discarding a run’s changes', async () => {
      const template = `bsm_bench_t${process.pid}`;
      const target = `bsm_bench_r${process.pid}`;
      const admin = new Client({ connectionString: adminUrl() });
      await admin.connect();
      try {
        await admin.query(`CREATE DATABASE ${template} TEMPLATE ${dbs[0]!.name}`);
        await recreateFromTemplate(admin, target, template);
        const url = new URL(adminUrl());
        url.pathname = `/${target}`;
        await withClient(url.toString(), (c) => c.query('UPDATE opportunities SET version = version + 1'));
        await recreateFromTemplate(admin, target, template);
        const report = await withClient(url.toString(), (c) => describeDataset(c));
        expect(report.fingerprint).toBe(first.fingerprint);
        await expect(recreateFromTemplate(admin, 'bulk_stage_move', template)).rejects.toThrow(/refusing/);
      } finally {
        await admin.query(`DROP DATABASE IF EXISTS ${target} WITH (FORCE)`);
        await admin.query(`DROP DATABASE IF EXISTS ${template} WITH (FORCE)`);
        await admin.end();
      }
    }, 60_000);
  });
});
