import { type Client } from 'pg';
import { runMigrations } from '../src/migrations/runner';
import { seed, SeedError, type SeedStep } from '../src/seed/seed';
import {
  createScratchDb,
  migrationDir,
  REPO_MIGRATIONS,
  runCli,
  type ScratchDb,
  withClient,
} from './helpers';

describe('seed', () => {
  let db: ScratchDb;
  beforeEach(async () => {
    db = await createScratchDb();
  });
  afterEach(() => db.drop());

  it('seeds the development dataset on a clean database, and re-seeding inserts nothing', async () => {
    await withClient(db.url, async (c) => {
      await runMigrations(c, REPO_MIGRATIONS);
      const first = await seed(c, REPO_MIGRATIONS);
      const second = await seed(c, REPO_MIGRATIONS);

      expect(first.steps).toEqual([
        { name: 'workspaces', inserted: 2 },
        { name: 'stages', inserted: 10 },
        { name: 'opportunities', inserted: 32 },
      ]);
      expect(second.steps.map((s) => s.inserted)).toEqual([0, 0, 0]);
      const { rows } = await c.query<{ n: number }>('SELECT count(*)::int AS n FROM opportunities');
      expect(rows[0]?.n).toBe(32);
    });
  });

  it('is deterministic: a clean database always gets the same ids and attributes', async () => {
    const snapshot = (c: Client) =>
      c.query<Record<string, unknown>>(`
        SELECT w.id::int AS ws, w.name AS workspace, s.position, s.id::int AS stage,
               o.id::int AS opp, o.name, o.owner_id::int AS owner, o.status,
               o.value_cents::int AS value, o.created_at
          FROM workspaces w
          JOIN stages s ON s.workspace_id = w.id
          LEFT JOIN opportunities o ON o.workspace_id = w.id AND o.stage_id = s.id
         ORDER BY w.id, s.position, o.id`);
    const other = await createScratchDb();
    try {
      const runs = await Promise.all(
        [db.url, other.url].map((url) =>
          withClient(url, async (c) => {
            await runMigrations(c, REPO_MIGRATIONS);
            await seed(c, REPO_MIGRATIONS);
            return (await snapshot(c)).rows;
          }),
        ),
      );
      expect(runs[0]).toEqual(runs[1]);
      const workspaces = [...new Set(runs[0]!.map((r) => `${String(r.ws)}:${String(r.workspace)}`))];
      expect(workspaces).toEqual(['1:Acme Corp', '2:Globex']);
    } finally {
      await other.drop();
    }
  });

  it('keeps every seeded deal in a stage of its own workspace, with varied owners and statuses', async () => {
    await withClient(db.url, async (c) => {
      await runMigrations(c, REPO_MIGRATIONS);
      await seed(c, REPO_MIGRATIONS);
      const { rows } = await c.query<{ ws: number; owners: number; statuses: string[]; stages: number }>(`
        SELECT o.workspace_id::int AS ws, count(DISTINCT o.owner_id)::int AS owners,
               array_agg(DISTINCT o.status ORDER BY o.status) AS statuses,
               count(DISTINCT o.stage_id)::int AS stages
          FROM opportunities o JOIN stages s ON s.id = o.stage_id AND s.workspace_id = o.workspace_id
         GROUP BY 1 ORDER BY 1`);
      expect(rows).toEqual([
        { ws: 1, owners: 4, statuses: ['abandoned', 'lost', 'open', 'won'], stages: 6 },
        { ws: 2, owners: 2, statuses: ['abandoned', 'lost', 'open', 'won'], stages: 4 },
      ]);
    });
  });

  it('refuses to seed while migrations are pending', async () => {
    const dir = await migrationDir({ '0001_t.sql': 'CREATE TABLE t (id int);' });
    await withClient(db.url, async (c) => {
      await expect(seed(c, dir)).rejects.toThrow(
        'refusing to seed: 1 pending migration(s) (0001_t.sql); run migrations first',
      );
    });
  });

  // The step contract that M1/M2 datasets follow: fixed keys + ON CONFLICT, one transaction.
  describe('step contract', () => {
    const dir = (): Promise<string> =>
      migrationDir({ '0001_t.sql': 'CREATE TABLE t (id int PRIMARY KEY);' });
    const insertFixed: SeedStep = {
      name: 'fixed rows',
      run: async (c) =>
        (await c.query('INSERT INTO t VALUES (1), (2), (3) ON CONFLICT DO NOTHING')).rowCount ?? 0,
    };

    it('is deterministic and idempotent', async () => {
      const migrations = await dir();
      await withClient(db.url, async (c) => {
        await runMigrations(c, migrations);
        expect((await seed(c, migrations, [insertFixed])).steps).toEqual([{ name: 'fixed rows', inserted: 3 }]);
        expect((await seed(c, migrations, [insertFixed])).steps).toEqual([{ name: 'fixed rows', inserted: 0 }]);
      });
    });

    it('is atomic: a failing step rolls back every earlier step', async () => {
      const migrations = await dir();
      const failing: SeedStep = {
        name: 'broken',
        run: async (c) => (await c.query('INSERT INTO t VALUES (NULL)')).rowCount ?? 0,
      };
      await withClient(db.url, async (c) => {
        await runMigrations(c, migrations);
        await expect(seed(c, migrations, [insertFixed, failing])).rejects.toThrow(SeedError);
        const { rows } = await c.query<{ n: number }>('SELECT count(*)::int AS n FROM t');
        expect(rows[0]?.n).toBe(0);
      });
    });
  });

  describe('CLI (dist/cli/seed.js)', () => {
    it('exits 0 on a migrated database', async () => {
      await withClient(db.url, (c) => runMigrations(c, REPO_MIGRATIONS));
      const { code, logs } = await runCli('cli/seed.js', { DATABASE_URL: db.url });
      expect(code).toBe(0);
      expect(logs).toContainEqual(expect.objectContaining({ msg: 'seed complete', process: 'seed' }));
    });

    it('exits 1 while migrations are pending', async () => {
      const migrations = await migrationDir({ '0001_t.sql': 'CREATE TABLE t (id int);' });
      const { code } = await runCli('cli/seed.js', { DATABASE_URL: db.url, MIGRATIONS_DIR: migrations });
      expect(code).toBe(1);
    });
  });
});
