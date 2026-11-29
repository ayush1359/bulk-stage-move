import { Inject, Module, type OnApplicationShutdown } from '@nestjs/common';
import { type Pool } from 'pg';
import { APP_CONFIG, LOGGER } from '../common/core.module';
import { type JsonLogger } from '../common/logger';
import { type AppConfig } from '../config/config';
import { createPool } from '../database/database';
import { WorkspaceGuard } from '../workspaces/workspace.guard';
import { BulkMovesController } from './bulk-moves.controller';
import { BulkMovesService, SUBMISSION_POOL } from './bulk-moves.service';
import { JobProgressService } from './job-progress.service';

/**
 * Bulk submission with its own bounded pool (Section 10: API submission pool = 2). A burst of
 * submissions queues here, each wait bounded by SUBMISSION_ACQUIRE_TIMEOUT_MS, instead of taking
 * the interactive pool's connections.
 */
@Module({
  controllers: [BulkMovesController],
  providers: [
    BulkMovesService,
    JobProgressService,
    WorkspaceGuard,
    {
      provide: SUBMISSION_POOL,
      inject: [APP_CONFIG, LOGGER],
      useFactory: (config: AppConfig, logger: JsonLogger): Pool =>
        createPool(config, logger, {
          purpose: 'submission',
          max: config.submission.poolMax,
          acquireTimeoutMs: config.submission.acquireTimeoutMs,
        }),
    },
  ],
})
export class BulkMovesModule implements OnApplicationShutdown {
  constructor(
    @Inject(SUBMISSION_POOL) private readonly pool: Pool,
    @Inject(LOGGER) private readonly logger: JsonLogger,
  ) {}

  async onApplicationShutdown(): Promise<void> {
    await this.pool.end();
    this.logger.info('submission pool closed', undefined, 'Database');
  }
}
