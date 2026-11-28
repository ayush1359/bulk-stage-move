import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { type ClientBase } from 'pg';

/**
 * Forward-only SQL migrations.
 *
 *  - Files are `migrations/NNNN_snake_name.sql`, applied in version order.
 *  - Each file runs in its own transaction together with its schema_migrations row, so a
 *    migration is either fully applied and recorded, or not at all. Files must therefore not
 *    contain BEGIN/COMMIT, nor statements that cannot run in a transaction.
 *  - A session advisory lock serializes concurrent runners.
 *  - Applied files are checksummed: editing one after it ran is an error, not a silent drift.
 *  - A pending version lower than the latest applied version is an error (no out-of-order runs).
 */

export const MIGRATION_FILENAME = /^(\d{4})_([a-z0-9_]+)\.sql$/;
/** Arbitrary constant identifying this application's migration lock. */
const MIGRATION_LOCK_KEY = 7_204_351_901;

export interface Migration {
  version: string;
  name: string;
  filename: string;
  sql: string;
  checksum: string;
}

export interface MigrationStatus {
  applied: string[];
  pending: Migration[];
}

export class MigrationError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'MigrationError';
  }
}

export async function discoverMigrations(dir: string): Promise<Migration[]> {
  const entries = (await readdir(dir)).filter((f) => f.endsWith('.sql')).sort();
  const migrations: Migration[] = [];
  const seen = new Set<string>();
  for (const filename of entries) {
    const match = MIGRATION_FILENAME.exec(filename);
    if (!match) {
      throw new MigrationError(`invalid migration filename "${filename}" (expected NNNN_snake_name.sql)`);
    }
    const [, version = '', name = ''] = match;
    if (seen.has(version)) throw new MigrationError(`duplicate migration version ${version}`);
    seen.add(version);
    const sql = await readFile(join(dir, filename), 'utf8');
    migrations.push({ version, name, filename, sql, checksum: sha256(sql) });
  }
  return migrations;
}

/** Compares disk with the database. Takes no lock: callers that apply must hold it. */
export async function migrationStatus(client: ClientBase, dir: string): Promise<MigrationStatus> {
  const onDisk = await discoverMigrations(dir);
  const applied = await readApplied(client);
  const byVersion = new Map(onDisk.map((m) => [m.version, m]));

  for (const row of applied) {
    const file = byVersion.get(row.version);
    if (!file) {
      throw new MigrationError(`migration ${row.version}_${row.name} is applied but missing on disk`);
    }
    if (file.checksum !== row.checksum) {
      throw new MigrationError(`migration ${file.filename} was modified after it was applied`);
    }
  }

  const appliedVersions = applied.map((r) => r.version);
  const latest = appliedVersions.at(-1);
  const pending = onDisk.filter((m) => !appliedVersions.includes(m.version));
  const outOfOrder = latest === undefined ? [] : pending.filter((m) => m.version < latest);
  if (outOfOrder.length > 0) {
    throw new MigrationError(
      `pending migration ${outOfOrder[0]?.filename} is older than applied version ${latest}`,
    );
  }
  return { applied: appliedVersions, pending };
}

/**
 * Applies every pending migration. Returns the filenames applied by this call (empty when the
 * database is already current). Throws MigrationError on the first failure; that migration's
 * transaction is rolled back and earlier ones stay applied.
 */
export async function runMigrations(
  client: ClientBase,
  dir: string,
  onApplied: (m: Migration, ms: number) => void = () => undefined,
): Promise<string[]> {
  await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version    text PRIMARY KEY,
        name       text NOT NULL,
        checksum   text NOT NULL,
        applied_at timestamptz NOT NULL DEFAULT now()
      )`);
    const { pending } = await migrationStatus(client, dir);
    const appliedNow: string[] = [];
    for (const migration of pending) {
      const started = Date.now();
      await client.query('BEGIN');
      try {
        await client.query(migration.sql);
        await client.query(
          'INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)',
          [migration.version, migration.name, migration.checksum],
        );
        await client.query('COMMIT');
      } catch (err) {
        // Best effort: if the connection itself failed, the original error is the useful one.
        await client.query('ROLLBACK').catch(() => undefined);
        throw new MigrationError(`migration ${migration.filename} failed: ${errorMessage(err)}`, {
          cause: err,
        });
      }
      appliedNow.push(migration.filename);
      onApplied(migration, Date.now() - started);
    }
    return appliedNow;
  } finally {
    // Best effort: the lock is session-scoped, so closing the connection also releases it.
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]).catch(() => undefined);
  }
}

async function readApplied(
  client: ClientBase,
): Promise<{ version: string; name: string; checksum: string }[]> {
  const exists = await client.query<{ present: boolean }>(
    "SELECT to_regclass('schema_migrations') IS NOT NULL AS present",
  );
  if (!exists.rows[0]?.present) return [];
  const { rows } = await client.query<{ version: string; name: string; checksum: string }>(
    'SELECT version, name, checksum FROM schema_migrations ORDER BY version',
  );
  return rows;
}

function sha256(text: string): string {
  return createHash('sha256').update(text).digest('hex');
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
