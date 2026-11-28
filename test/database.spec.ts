import { JsonLogger } from '../src/common/logger';
import { createPool, ping } from '../src/database/database';
import { createScratchDb, type ScratchDb, testConfig, UNREACHABLE_DB_URL } from './helpers';

describe('PostgreSQL readiness and connectivity', () => {
  let db: ScratchDb;
  beforeAll(async () => {
    db = await createScratchDb();
  });
  afterAll(() => db.drop());

  const logger = new JsonLogger('worker', 'test', 'fatal');

  it('connects with an attributable application_name on a supported server version', async () => {
    const config = testConfig('worker', { DATABASE_URL: db.url, INSTANCE_ID: 'conn-test' });
    const pool = createPool(config, logger);
    try {
      await ping(pool);
      const { rows } = await pool.query<{ version: number; app: string }>(
        `SELECT current_setting('server_version_num')::int AS version,
                current_setting('application_name') AS app`,
      );
      expect(rows[0]?.version).toBeGreaterThanOrEqual(170000);
      expect(rows[0]?.app).toBe('bsm-worker:conn-test');
    } finally {
      await pool.end();
    }
  });

  it('enforces the configured pool size', async () => {
    const pool = createPool(testConfig('worker', { DATABASE_URL: db.url }), logger);
    try {
      expect(pool.options.max).toBe(1);
    } finally {
      await pool.end();
    }
  });

  it('reports an unreachable database as an error rather than hanging', async () => {
    const config = testConfig('api', {
      DATABASE_URL: UNREACHABLE_DB_URL,
      DB_CONNECT_TIMEOUT_MS: '1000',
    });
    const pool = createPool(config, logger);
    try {
      await expect(ping(pool)).rejects.toThrow();
    } finally {
      await pool.end();
    }
  });
});
