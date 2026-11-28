import 'reflect-metadata';
import { bootConfig, fallbackLogger } from './common/boot';
import { exitOnBootFailure, ShutdownController } from './common/lifecycle';
import { createWorkerApp } from './worker/worker.module';

/** Worker process: no HTTP server. One job loop per replica (from M4). */
async function main(): Promise<void> {
  const { config, logger } = bootConfig('worker');
  const shutdown = new ShutdownController(logger, config.shutdownTimeoutMs);
  logger.info('worker starting', { node: process.version }, 'Bootstrap');

  shutdown.attach(await createWorkerApp(config, logger));
}

main().catch((err: unknown) => exitOnBootFailure(fallbackLogger('worker'), err));
