import { Client, Pool, type PoolClient } from 'pg';
import { type AppConfig } from '../config/config';
import { type JsonLogger, serializeError } from '../common/logger';

/**
 * Creates this process's connection pool. Each process owns exactly one bounded pool (Section 10);
 * application_name makes every connection attributable in pg_stat_activity.
 */
export function createPool(
  config: AppConfig,
  logger: JsonLogger,
  options: { purpose?: string; max?: number; acquireTimeoutMs?: number } = {},
): Pool {
  const pool = new Pool({
    connectionString: config.database.url,
    max: options.max ?? config.database.poolMax,
    // Bounds both waiting for a free pooled connection and opening a new one.
    connectionTimeoutMillis: options.acquireTimeoutMs ?? config.database.connectTimeoutMs,
    // The worker keeps its single connection open; idle API connections are recycled.
    idleTimeoutMillis: config.role === 'worker' ? 0 : 30_000,
    application_name: applicationName(config, options.purpose),
    // Worker sessions: a connection frozen inside a transaction is killed after 15s, which
    // releases its row locks (Section 6). API transactions are short and need no such guard.
    ...(config.role === 'worker' ? { idle_in_transaction_session_timeout: 15_000 } : {}),
  });
  // An idle client can fail (e.g. the server restarts). Without a listener pg would crash the process.
  pool.on('error', (err) => {
    logger.info('idle database connection failed', { err: serializeError(err) }, 'Database');
  });
  return pool;
}

export function applicationName(config: Pick<AppConfig, 'role' | 'instanceId'>, purpose?: string): string {
  const role = purpose ? `${config.role}-${purpose}` : config.role;
  return `bsm-${role}:${config.instanceId}`.slice(0, 63);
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

/** Anything that can run a query: the pool (one statement) or a transaction's client. */
export type Queryable = Pick<Pool, 'query'> | Pick<PoolClient, 'query'>;

/**
 * Runs `fn` in one READ COMMITTED transaction on a dedicated connection. Commits if `fn`
 * resolves; rolls back and rethrows if it throws. A connection whose ROLLBACK fails is
 * discarded instead of being returned to the pool in an unknown state.
 */
export async function withTransaction<T>(pool: Pool, fn: (tx: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  const unguard = guardCheckedOutClient(client);
  let broken: Error | undefined;
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch((rollbackErr: unknown) => {
      broken = rollbackErr instanceof Error ? rollbackErr : new Error(String(rollbackErr));
    });
    throw err;
  } finally {
    unguard();
    client.release(broken);
  }
}

/**
 * pg-pool removes its error listener while a client is checked out. If the connection then dies
 * between statements, the client emits 'error' with no listener, which would crash the process.
 * The failure still surfaces through the next query; this listener only prevents the crash.
 * Returns the function that removes it (call before release).
 */
export function guardCheckedOutClient(client: PoolClient): () => void {
  const ignore = (): void => undefined;
  client.on('error', ignore);
  return () => {
    client.removeListener('error', ignore);
  };
}

/** True when `err` is a PostgreSQL error with this SQLSTATE (e.g. '55P03' lock_not_available). */
export function isPgError(err: unknown, sqlstate: string): boolean {
  return err instanceof Error && (err as { code?: unknown }).code === sqlstate;
}

/** bigint columns arrive as strings; ids and amounts must fit a JS number exactly. */
export function toSafeInt(value: string | number): number {
  const n = typeof value === 'number' ? value : Number(value);
  if (!Number.isSafeInteger(n)) throw new Error(`integer out of safe range: ${String(value)}`);
  return n;
}
