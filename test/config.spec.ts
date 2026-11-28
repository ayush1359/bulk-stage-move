import { ConfigError, loadConfig } from '../src/config/config';

const URL_OK = 'postgres://u:p@localhost:5432/db';

describe('loadConfig', () => {
  it('applies the documented defaults per role', () => {
    const api = loadConfig('api', { DATABASE_URL: URL_OK, INSTANCE_ID: 'a1' });
    expect(api).toMatchObject({
      role: 'api',
      instanceId: 'a1',
      logLevel: 'log',
      api: { host: '0.0.0.0', port: 3000 },
      database: { url: URL_OK, poolMax: 5 },
      worker: { readyFile: null },
    });
    expect(loadConfig('worker', { DATABASE_URL: URL_OK }).database.poolMax).toBe(1);
    // Section 10: a separate, bounded submission pool of 2.
    expect(api.submission).toEqual({ poolMax: 2, acquireTimeoutMs: 10_000, statementTimeoutMs: 15_000 });
  });

  it('reads overrides', () => {
    const cfg = loadConfig('worker', {
      DATABASE_URL: URL_OK,
      WORKER_DB_POOL_MAX: '2',
      LOG_LEVEL: 'debug',
      WORKER_READY_FILE: '/tmp/r',
      SHUTDOWN_TIMEOUT_MS: '5000',
    });
    expect(cfg).toMatchObject({
      logLevel: 'debug',
      shutdownTimeoutMs: 5000,
      database: { poolMax: 2 },
      worker: { readyFile: '/tmp/r' },
    });
  });

  it('fails fast, reporting every problem at once', () => {
    let error: unknown;
    try {
      loadConfig('api', { PORT: 'eighty', LOG_LEVEL: 'loud', API_DB_POOL_MAX: '0' });
    } catch (err) {
      error = err;
    }
    expect(error).toBeInstanceOf(ConfigError);
    expect((error as ConfigError).problems).toEqual([
      'DATABASE_URL is required',
      expect.stringContaining('LOG_LEVEL must be one of'),
      expect.stringContaining('API_DB_POOL_MAX must be an integer between 1 and 50'),
      expect.stringContaining('PORT must be an integer'),
    ]);
  });

  it.each([
    ['not a url', 'DATABASE_URL is not a valid URL'],
    ['mysql://u:p@h/db', 'DATABASE_URL must use postgres://'],
  ])('rejects DATABASE_URL=%s', (value, message) => {
    expect(() => loadConfig('worker', { DATABASE_URL: value })).toThrow(message);
  });
});
