import { appendFile } from 'node:fs/promises';
import { join } from 'node:path';
import { type Client } from 'pg';
import { discoverMigrations, MigrationError, migrationStatus, runMigrations } from '../src/migrations/runner';
import {
  createScratchDb,
  migrationDir,
  REPO_MIGRATIONS,
  runCli,
  type ScratchDb,
  withClient,
} from './helpers';

const M1 = 'CREATE TABLE widgets (id int PRIMARY KEY);';
const M2 = "INSERT INTO widgets VALUES (1), (2);\nCREATE TABLE gadgets (id int PRIMARY KEY);";

async function tables(url: string): Promise<string[]> {
  return withClient(url, async (c) => {
    const { rows } = await c.query<{ t: string }>(
      "SELECT tablename AS t FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
    );
    return rows.map((r) => r.t);
  });
}

async function recorded(url: string): Promise<{ version: string; applied_at: Date }[]> {
  return withClient(url, async (c) => {
    const { rows } = await c.query<{ version: string; applied_at: Date }>(
      'SELECT version, applied_at FROM schema_migrations ORDER BY version',
    );
    return rows;
  });
}

describe('migration runner', () => {
  let db: ScratchDb;
  beforeEach(async () => {
    db = await createScratchDb();
  });
  afterEach(() => db.drop());

  const migrate = (dir: string): Promise<string[]> => withClient(db.url, (c) => runMigrations(c, dir));

  it('applies discovered migrations in version order on a clean database', async () => {
    // Written out of order on purpose: discovery must sort by version.
    const dir = await migrationDir({ '0002_add_gadgets.sql': M2, '0001_create_widgets.sql': M1 });

    expect(await migrate(dir)).toEqual(['0001_create_widgets.sql', '0002_add_gadgets.sql']);
    expect(await tables(db.url)).toEqual(['gadgets', 'schema_migrations', 'widgets']);
    expect((await recorded(db.url)).map((r) => r.version)).toEqual(['0001', '0002']);
  });

  it('is idempotent: a second run applies nothing and leaves the record untouched', async () => {
    const dir = await migrationDir({ '0001_create_widgets.sql': M1, '0002_add_gadgets.sql': M2 });
    await migrate(dir);
    const before = await recorded(db.url);

    expect(await migrate(dir)).toEqual([]);
    expect(await recorded(db.url)).toEqual(before);
    // M2's INSERT would fail with a duplicate key if it had been re-run.
    const count = await withClient(db.url, (c) => c.query('SELECT count(*)::int AS n FROM widgets'));
    expect(count.rows[0]).toEqual({ n: 2 });
  });

  it('applies only the new migration when one is added later', async () => {
    const dir = await migrationDir({ '0001_create_widgets.sql': M1 });
    await migrate(dir);
    await appendFile(join(dir, '0002_add_gadgets.sql'), M2);

    expect(await migrate(dir)).toEqual(['0002_add_gadgets.sql']);
  });

  it('rolls back a failing migration entirely, keeps earlier ones, and can resume once fixed', async () => {
    const dir = await migrationDir({
      '0001_create_widgets.sql': M1,
      '0002_broken.sql': 'CREATE TABLE half_done (id int);\nSELECT * FROM no_such_table;',
    });

    const failure = migrate(dir);
    await expect(failure).rejects.toBeInstanceOf(MigrationError);
    await expect(failure).rejects.toThrow(
      'migration 0002_broken.sql failed: relation "no_such_table" does not exist',
    );
    // 0001 committed; 0002's first statement was rolled back with it and it is not recorded.
    expect(await tables(db.url)).toEqual(['schema_migrations', 'widgets']);
    expect((await recorded(db.url)).map((r) => r.version)).toEqual(['0001']);

    const fixed = await migrationDir({
      '0001_create_widgets.sql': M1,
      '0002_broken.sql': 'CREATE TABLE half_done (id int);',
    });
    expect(await migrate(fixed)).toEqual(['0002_broken.sql']);
  });

  it('refuses to run when an applied migration was edited', async () => {
    const dir = await migrationDir({ '0001_create_widgets.sql': M1 });
    await migrate(dir);
    await appendFile(join(dir, '0001_create_widgets.sql'), '\n-- edited');

    await expect(migrate(dir)).rejects.toThrow('0001_create_widgets.sql was modified after it was applied');
  });

  it('refuses when an applied migration is missing on disk', async () => {
    await migrate(await migrationDir({ '0001_create_widgets.sql': M1 }));
    await expect(migrate(await migrationDir({}))).rejects.toThrow('applied but missing on disk');
  });

  it('refuses a pending migration older than the latest applied one', async () => {
    await migrate(await migrationDir({ '0002_add_gadgets.sql': 'SELECT 1;' }));
    const dir = await migrationDir({ '0001_create_widgets.sql': M1, '0002_add_gadgets.sql': 'SELECT 1;' });
    await expect(migrate(dir)).rejects.toThrow('older than applied version 0002');
  });

  it('rejects malformed filenames and duplicate versions before touching the database', async () => {
    await expect(discoverMigrations(await migrationDir({ 'create.sql': M1 }))).rejects.toThrow(
      'invalid migration filename "create.sql"',
    );
    await expect(
      discoverMigrations(await migrationDir({ '0001_a.sql': M1, '0001_b.sql': M1 })),
    ).rejects.toThrow('duplicate migration version 0001');
  });

  it('serializes concurrent runners: each migration is applied exactly once', async () => {
    const dir = await migrationDir({
      '0001_create_widgets.sql': `${M1}\nSELECT pg_sleep(0.3);`,
      '0002_add_gadgets.sql': M2,
    });
    const results = await Promise.all([migrate(dir), migrate(dir), migrate(dir)]);

    expect(results.flat().sort()).toEqual(['0001_create_widgets.sql', '0002_add_gadgets.sql']);
    expect((await recorded(db.url)).map((r) => r.version)).toEqual(['0001', '0002']);
  });

  it("applies the repository's migrations on a clean database, then reports nothing pending", async () => {
    await migrate(REPO_MIGRATIONS);
    expect(await migrate(REPO_MIGRATIONS)).toEqual([]);
    const status = await withClient(db.url, (c: Client) => migrationStatus(c, REPO_MIGRATIONS));
    expect(status.pending).toEqual([]);
  });

  describe('CLI (dist/cli/migrate.js)', () => {
    it('exits 0 and logs what it applied; a re-run applies nothing', async () => {
      const dir = await migrationDir({ '0001_create_widgets.sql': M1 });
      const env = { DATABASE_URL: db.url, MIGRATIONS_DIR: dir };

      const first = await runCli('cli/migrate.js', env);
      expect(first.code).toBe(0);
      expect(first.logs).toContainEqual(
        expect.objectContaining({ msg: 'migrations complete', appliedCount: 1, process: 'migrate' }),
      );

      const second = await runCli('cli/migrate.js', env);
      expect(second.code).toBe(0);
      expect(second.logs).toContainEqual(expect.objectContaining({ msg: 'migrations complete', appliedCount: 0 }));
    });

    it('exits 1 when a migration fails', async () => {
      const dir = await migrationDir({ '0001_broken.sql': 'SELECT * FROM no_such_table;' });
      const { code, logs } = await runCli('cli/migrate.js', { DATABASE_URL: db.url, MIGRATIONS_DIR: dir });

      expect(code).toBe(1);
      expect(logs).toContainEqual(expect.objectContaining({ level: 'error', msg: 'migration run failed' }));
    });

    it('status lists applied and pending migrations', async () => {
      const dir = await migrationDir({ '0001_create_widgets.sql': M1 });
      const { code, logs } = await runCli('cli/migrate.js', { DATABASE_URL: db.url, MIGRATIONS_DIR: dir }, [
        'status',
      ]);
      expect(code).toBe(0);
      expect(logs).toContainEqual(
        expect.objectContaining({ msg: 'migration status', applied: [], pending: ['0001_create_widgets.sql'] }),
      );
    });
  });
});
