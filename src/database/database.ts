import { Client, Pool } from 'pg';
import { type AppConfig } from '../config/config';
import { type JsonLogger, serializeError } from '../common/logger';

/**
 * Creates this process's connection pool. Each process owns exactly one bounded pool (Section 10);
 * application_name makes every connection attributable in pg_stat_activity.
 */
export function createPool(config: AppConfig, logger: JsonLogger): Pool {
  const pool = new Pool({
    connectionString: config.database.url,
    max: config.database.poolMax,
    connectionTimeoutMillis: config.database.connectTimeoutMs,
    // The worker keeps its single connection open; idle API connections are recycled.
    idleTimeoutMillis: config.role === 'worker' ? 0 : 30_000,
    application_name: applicationName(config),
  });
  // An idle client can fail (e.g. the server restarts). Without a listener pg would crash the process.
  pool.on('error', (err) => {
    logger.info('idle database connection failed', { err: serializeError(err) }, 'Database');
  });
  return pool;
}

export function applicationName(config: Pick<AppConfig, 'role' | 'instanceId'>): string {
  return `bsm-${config.role}:${config.instanceId}`.slice(0, 63);
}

/** Round-trips to the server. Throws if the database is unreachable. */
export async function ping(pool: Pool): Promise<void> {
  await pool.query('SELECT 1');
}

/** A single connection for one-shot CLI processes (migrate, seed). The caller must end() it. */
export async function connectClient(config: AppConfig): Promise<Client> {
  const client = new Client({
    connectionString: config.database.url,
    connectionTimeoutMillis: config.database.connectTimeoutMs,
    application_name: applicationName(config),
  });
  await client.connect();
  return client;
}
