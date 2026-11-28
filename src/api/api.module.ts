import { type DynamicModule, Module, type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CoreModule } from '../common/core.module';
import { type JsonLogger } from '../common/logger';
import { type AppConfig } from '../config/config';
import { HealthController } from './health.controller';

@Module({})
export class ApiModule {
  static register(config: AppConfig, logger: JsonLogger): DynamicModule {
    return {
      module: ApiModule,
      imports: [CoreModule.register(config, logger)],
      controllers: [HealthController],
    };
  }
}

/** Builds the HTTP application without listening. Shared by main.api.ts and the tests. */
export async function createApiApp(config: AppConfig, logger: JsonLogger): Promise<INestApplication> {
  // abortOnError: false makes a failed bootstrap throw instead of calling process.abort().
  return NestFactory.create(ApiModule.register(config, logger), { logger, abortOnError: false });
}
