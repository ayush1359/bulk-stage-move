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

  it('seeds the repository dataset on a migrated database, and re-seeding is a no-op', async () => {
    await withClient(db.url, async (c) => {
      await runMigrations(c, REPO_MIGRATIONS);
      const first = await seed(c, REPO_MIGRATIONS);
      const second = await seed(c, REPO_MIGRATIONS);
      expect(second.steps.every((s) => s.inserted === 0)).toBe(true);
      expect(second.steps.map((s) => s.name)).toEqual(first.steps.map((s) => s.name));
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
