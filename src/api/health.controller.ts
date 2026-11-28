import { Controller, Get, Inject, ServiceUnavailableException } from '@nestjs/common';
import { type Pool } from 'pg';
import { LOGGER, PG_POOL } from '../common/core.module';
import { type JsonLogger, serializeError } from '../common/logger';
import { ping } from '../database/database';

@Controller('health')
export class HealthController {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(LOGGER) private readonly logger: JsonLogger,
  ) {}

  /** Liveness: the process is up and serving HTTP. Never touches the database. */
  @Get()
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** Readiness: the process can reach PostgreSQL. 503 otherwise. */
  @Get('ready')
  async ready(): Promise<{ status: 'ok'; checks: { database: 'up' } }> {
    try {
      await ping(this.pool);
      return { status: 'ok', checks: { database: 'up' } };
    } catch (err) {
      this.logger.info('readiness check failed', { err: serializeError(err) }, 'Health');
      throw new ServiceUnavailableException({
        status: 'unavailable',
        checks: { database: 'down' },
      });
    }
  }
}
