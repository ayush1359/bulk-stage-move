import { bootConfig, fallbackLogger } from '../common/boot';
import { serializeError } from '../common/logger';
import { connectClient } from '../database/database';
import { migrationStatus, runMigrations } from '../migrations/runner';

/**
 * Usage: node dist/cli/migrate.js [up|status]
 * Exits 0 on success, 1 on any failure (including a failed migration).
 */
async function main(): Promise<void> {
  const command = process.argv[2] ?? 'up';
  if (command !== 'up' && command !== 'status') {
    throw new Error(`unknown command "${command}" (expected "up" or "status")`);
  }
  const { config, logger } = bootConfig('migrate');
  const client = await connectClient(config);
  try {
    if (command === 'status') {
      const { applied, pending } = await migrationStatus(client, config.migrationsDir);
      logger.info('migration status', {
        applied,
        pending: pending.map((m) => m.filename),
      });
      return;
    }
    logger.info('applying migrations', { dir: config.migrationsDir });
    const applied = await runMigrations(client, config.migrationsDir, (m, ms) =>
      logger.info('migration applied', { migration: m.filename, ms }),
    );
    logger.info('migrations complete', { appliedCount: applied.length, applied });
  } finally {
    await client.end();
  }
}

main().catch((err: unknown) => {
  fallbackLogger('migrate').error({ msg: 'migration run failed', err: serializeError(err) });
  process.exitCode = 1;
});
