import { rm, writeFile } from 'node:fs/promises';
import {
  type BeforeApplicationShutdown,
  type DynamicModule,
  Inject,
  Injectable,
  type INestApplicationContext,
  Module,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { type Pool } from 'pg';
import { APP_CONFIG, CoreModule, LOGGER, PG_POOL } from '../common/core.module';
import { type JsonLogger } from '../common/logger';
import { type AppConfig } from '../config/config';
import { ping } from '../database/database';

/**
 * M0 worker: proves the process boots, holds its database connection and shuts down cleanly.
 * Claiming and chunk execution arrive in M4; until then the worker is deliberately idle.
 */
@Injectable()
export class WorkerRuntime implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private idleTimer: NodeJS.Timeout | undefined;

  constructor(
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(LOGGER) private readonly logger: JsonLogger,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    // Opens the replica's single pooled connection; boot fails if PostgreSQL is unreachable.
    await ping(this.pool);
    // Keeps the event loop alive while there is no job loop yet (M4 replaces this).
    this.idleTimer = setInterval(() => undefined, 2 ** 31 - 1);
    if (this.config.worker.readyFile) {
      await writeFile(this.config.worker.readyFile, `${process.pid}\n`);
    }
    this.logger.info('worker ready', { poolMax: this.config.database.poolMax }, 'Worker');
  }

  async beforeApplicationShutdown(): Promise<void> {
    clearInterval(this.idleTimer);
    if (this.config.worker.readyFile) {
      await rm(this.config.worker.readyFile, { force: true });
    }
    this.logger.info('worker stopping', undefined, 'Worker');
  }
}

@Module({})
export class WorkerModule {
  static register(config: AppConfig, logger: JsonLogger): DynamicModule {
    return {
      module: WorkerModule,
      imports: [CoreModule.register(config, logger)],
      providers: [WorkerRuntime],
    };
  }
}

/** Builds and initializes the worker application context. Shared by main.worker.ts and the tests. */
export async function createWorkerApp(
  config: AppConfig,
  logger: JsonLogger,
): Promise<INestApplicationContext> {
  const app = await NestFactory.createApplicationContext(WorkerModule.register(config, logger), {
    logger,
    abortOnError: false,
  });
  await app.init();
  return app;
}
