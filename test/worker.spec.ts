import { existsSync } from 'node:fs';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runMigrations } from '../src/migrations/runner';
import { JsonLogger } from '../src/common/logger';
import { createWorkerApp } from '../src/worker/worker.module';
import {
  createScratchDb,
  REPO_MIGRATIONS,
  type ScratchDb,
  testConfig,
  UNREACHABLE_DB_URL,
  withClient,
} from './helpers';

async function workerConnections(db: ScratchDb, appName: string): Promise<number> {
  return withClient(db.url, async (c) => {
    const { rows } = await c.query<{ n: number }>(
      'SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = $1 AND application_name = $2',
      [db.name, appName],
    );
    return rows[0]?.n ?? 0;
  });
}

describe('worker (in-process)', () => {
  let db: ScratchDb;
  beforeAll(async () => {
    db = await createScratchDb();
    // The worker's job loop needs the schema (it polls bulk_jobs from its first second).
    await withClient(db.url, (c) => runMigrations(c, REPO_MIGRATIONS));
  });
  afterAll(() => db.drop());

  const logger = new JsonLogger('worker', 'test', 'fatal');

  it('boots holding exactly one connection, signals readiness, and releases both on close', async () => {
    const readyFile = join(await mkdtemp(join(tmpdir(), 'bsm-worker-')), 'ready');
    const config = testConfig('worker', {
      DATABASE_URL: db.url,
      INSTANCE_ID: 'w-inproc',
      WORKER_READY_FILE: readyFile,
    });

    const app = await createWorkerApp(config, logger);
    try {
      expect(existsSync(readyFile)).toBe(true);
      expect(await workerConnections(db, 'bsm-worker:w-inproc')).toBe(1);
    } finally {
      await app.close(); // stops the job loop even if an assertion failed
    }
    expect(existsSync(readyFile)).toBe(false);
    expect(await workerConnections(db, 'bsm-worker:w-inproc')).toBe(0);
  });

  it('fails to boot when the database is unreachable', async () => {
    const config = testConfig('worker', {
      DATABASE_URL: UNREACHABLE_DB_URL,
      DB_CONNECT_TIMEOUT_MS: '1000',
    });
    await expect(createWorkerApp(config, logger)).rejects.toThrow();
  });
});
