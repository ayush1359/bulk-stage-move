import { bootConfig, fallbackLogger } from '../common/boot';
import { serializeError } from '../common/logger';
import { connectClient } from '../database/database';
import { seed } from '../seed/seed';

/** Usage: node dist/cli/seed.js. Idempotent; exits 1 on failure or pending migrations. */
async function main(): Promise<void> {
  const { config, logger } = bootConfig('seed');
  const client = await connectClient(config);
  try {
    const result = await seed(client, config.migrationsDir);
    logger.info('seed complete', {
      steps: result.steps,
      inserted: result.steps.reduce((sum, s) => sum + s.inserted, 0),
    });
  } finally {
    await client.end();
  }
}

main().catch((err: unknown) => {
  fallbackLogger('seed').error({ msg: 'seed failed', err: serializeError(err) });
  process.exitCode = 1;
});
