import 'reflect-metadata';
import { type Server } from 'node:http';
import { type AddressInfo } from 'node:net';
import { createApiApp } from './api/api.module';
import { bootConfig, fallbackLogger } from './common/boot';
import { exitOnBootFailure, ShutdownController } from './common/lifecycle';

/** API process: HTTP endpoints only. Never moves opportunities on behalf of a job. */
async function main(): Promise<void> {
  const { config, logger } = bootConfig('api');
  const shutdown = new ShutdownController(logger, config.shutdownTimeoutMs);
  logger.info('api starting', { node: process.version }, 'Bootstrap');

  const app = await createApiApp(config, logger);
  await app.listen(config.api.port, config.api.host);
  shutdown.attach(app);

  const { port } = (app.getHttpServer() as Server).address() as AddressInfo;
  logger.info('api listening', { host: config.api.host, port }, 'Bootstrap');
}

main().catch((err: unknown) => exitOnBootFailure(fallbackLogger('api'), err));
