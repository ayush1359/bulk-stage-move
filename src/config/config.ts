import { hostname } from 'node:os';
import { resolve } from 'node:path';

/** Which process is running. Every log line and DB connection carries it. */
export type ProcessRole = 'api' | 'worker' | 'migrate' | 'seed';

export const LOG_LEVELS = ['fatal', 'error', 'warn', 'log', 'debug', 'verbose'] as const;
export type LogLevel = (typeof LOG_LEVELS)[number];

export interface AppConfig {
  role: ProcessRole;
  /** Stable identity of this process instance (container hostname by default). */
  instanceId: string;
  logLevel: LogLevel;
  shutdownTimeoutMs: number;
  database: {
    url: string;
    /** Pool size for this process (API interactive pool = 5, worker = 1; Section 10). */
    poolMax: number;
    connectTimeoutMs: number;
  };
  api: { host: string; port: number };
  /** API submission pool (Section 10): a bulkhead so bulk submissions never use interactive connections. */
  submission: { poolMax: number; acquireTimeoutMs: number; statementTimeoutMs: number };
  worker: {
    readyFile: string | null;
    /** Items per chunk transaction (Section 6: 500). */
    chunkSize: number;
    /** Lease length; renewed at the start of every chunk (Section 6: 30s). */
    leaseTtlMs: number;
    /** Pause between claim attempts when no job is available (Section 6: 1s). */
    pollIntervalMs: number;
    /** A worker yields its job after holding it this long (Section 6/10: 20s). */
    timeSliceMs: number;
    /** Items per second per job (Section 6/10: 2,000, an initial assumption). */
    pacingRowsPerSec: number;
  };
  migrationsDir: string;
}

export class ConfigError extends Error {
  constructor(readonly problems: string[]) {
    super(`Invalid configuration:\n  - ${problems.join('\n  - ')}`);
    this.name = 'ConfigError';
  }
}

type Env = Record<string, string | undefined>;

const DEFAULT_POOL_MAX: Record<ProcessRole, number> = { api: 5, worker: 1, migrate: 1, seed: 1 };

/**
 * Reads and validates configuration once, at process start. Collects every problem before
 * throwing so a misconfigured deployment fails with one complete message.
 */
export function loadConfig(role: ProcessRole, env: Env = process.env): AppConfig {
  const problems: string[] = [];

  const int = (name: string, fallback: number, min: number, max: number): number => {
    const raw = env[name];
    if (raw === undefined || raw === '') return fallback;
    const value = Number(raw);
    if (!Number.isInteger(value) || value < min || value > max) {
      problems.push(`${name} must be an integer between ${min} and ${max} (got "${raw}")`);
      return fallback;
    }
    return value;
  };

  const databaseUrl = env.DATABASE_URL ?? '';
  if (databaseUrl === '') {
    problems.push('DATABASE_URL is required');
  } else {
    try {
      const { protocol } = new URL(databaseUrl);
      if (protocol !== 'postgres:' && protocol !== 'postgresql:') {
        problems.push(`DATABASE_URL must use postgres:// or postgresql:// (got "${protocol}")`);
      }
    } catch {
      problems.push('DATABASE_URL is not a valid URL');
    }
  }

  const logLevel = (env.LOG_LEVEL ?? 'log') as LogLevel;
  if (!LOG_LEVELS.includes(logLevel)) {
    problems.push(`LOG_LEVEL must be one of ${LOG_LEVELS.join(', ')} (got "${String(logLevel)}")`);
  }

  const poolVar = role === 'api' ? 'API_DB_POOL_MAX' : role === 'worker' ? 'WORKER_DB_POOL_MAX' : '';
  const poolMax = poolVar ? int(poolVar, DEFAULT_POOL_MAX[role], 1, 50) : DEFAULT_POOL_MAX[role];

  const config: AppConfig = {
    role,
    instanceId: env.INSTANCE_ID || hostname(),
    logLevel,
    shutdownTimeoutMs: int('SHUTDOWN_TIMEOUT_MS', 10_000, 100, 120_000),
    database: {
      url: databaseUrl,
      poolMax,
      connectTimeoutMs: int('DB_CONNECT_TIMEOUT_MS', 5_000, 100, 60_000),
    },
    // PORT=0 asks the OS for a free port (used by tests).
    api: { host: env.API_HOST || '0.0.0.0', port: int('PORT', 3000, 0, 65535) },
    submission: {
      poolMax: int('API_SUBMISSION_POOL_MAX', 2, 1, 20),
      // Bounded wait for a free submission connection; past it the request gets 503.
      acquireTimeoutMs: int('SUBMISSION_ACQUIRE_TIMEOUT_MS', 10_000, 100, 120_000),
      // statement_timeout for the submission transaction (Section 5: 15s, tuned by benchmark).
      statementTimeoutMs: int('SUBMISSION_STATEMENT_TIMEOUT_MS', 15_000, 100, 600_000),
    },
    // Initial values from Section 6, tuned later by benchmark; tests shrink them (Section 13).
    worker: {
      readyFile: env.WORKER_READY_FILE || null,
      chunkSize: int('WORKER_CHUNK_SIZE', 500, 1, 5_000),
      leaseTtlMs: int('WORKER_LEASE_TTL_MS', 30_000, 1_000, 600_000),
      pollIntervalMs: int('WORKER_POLL_INTERVAL_MS', 1_000, 10, 60_000),
      timeSliceMs: int('WORKER_TIME_SLICE_MS', 20_000, 100, 600_000),
      pacingRowsPerSec: int('WORKER_PACING_ROWS_PER_SEC', 2_000, 1, 1_000_000),
    },
    // Resolves to <repo>/migrations from both src/config (tests) and dist/config (built).
    migrationsDir: env.MIGRATIONS_DIR || resolve(__dirname, '../../migrations'),
  };

  // The pacing pause after a full chunk must stay well inside the lease, which only a chunk renews.
  const { chunkSize, pacingRowsPerSec, leaseTtlMs } = config.worker;
  if ((chunkSize / pacingRowsPerSec) * 1000 > leaseTtlMs / 2) {
    problems.push(
      `WORKER_CHUNK_SIZE / WORKER_PACING_ROWS_PER_SEC (${chunkSize} / ${pacingRowsPerSec}) must pause less than half of WORKER_LEASE_TTL_MS (${leaseTtlMs})`,
    );
  }

  if (problems.length > 0) throw new ConfigError(problems);
  return config;
}
