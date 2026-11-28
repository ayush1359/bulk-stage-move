import { existsSync } from 'node:fs';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { JsonLogger } from '../src/common/logger';
import { createWorkerApp } from '../src/worker/worker.module';
import { createScratchDb, type ScratchDb, testConfig, UNREACHABLE_DB_URL, withClient } from './helpers';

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
    expect(existsSync(readyFile)).toBe(true);
    expect(await workerConnections(db, 'bsm-worker:w-inproc')).toBe(1);

    await app.close();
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
