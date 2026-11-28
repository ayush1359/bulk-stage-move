import { type DynamicModule, Module, type INestApplication } from '@nestjs/common';
import { APP_FILTER, NestFactory } from '@nestjs/core';
import { CoreModule } from '../common/core.module';
import { type JsonLogger } from '../common/logger';
import { type AppConfig } from '../config/config';
import { BulkMovesModule } from '../bulk-moves/bulk-moves.module';
import { OpportunitiesModule } from '../opportunities/opportunities.module';
import { ApiExceptionFilter } from './errors';
import { HealthController } from './health.controller';

@Module({})
export class ApiModule {
  static register(config: AppConfig, logger: JsonLogger): DynamicModule {
    return {
      module: ApiModule,
      imports: [CoreModule.register(config, logger), OpportunitiesModule, BulkMovesModule],
      controllers: [HealthController],
      providers: [{ provide: APP_FILTER, useClass: ApiExceptionFilter }],
    };
  }
}

/** Builds the HTTP application without listening. Shared by main.api.ts and the tests. */
export async function createApiApp(config: AppConfig, logger: JsonLogger): Promise<INestApplication> {
  // abortOnError: false makes a failed bootstrap throw instead of calling process.abort().
  return NestFactory.create(ApiModule.register(config, logger), { logger, abortOnError: false });
}
