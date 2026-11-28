import { Controller, Get, Inject, Res } from '@nestjs/common';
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

  /**
   * Readiness: the process can reach PostgreSQL; 503 otherwise. The status is set directly rather
   * than thrown, so this probe body is not rewritten into the API error envelope.
   */
  @Get('ready')
  async ready(
    @Res({ passthrough: true }) res: { status(code: number): unknown },
  ): Promise<{ status: 'ok' | 'unavailable'; checks: { database: 'up' | 'down' } }> {
    try {
      await ping(this.pool);
      return { status: 'ok', checks: { database: 'up' } };
    } catch (err) {
      this.logger.info('readiness check failed', { err: serializeError(err) }, 'Health');
      res.status(503);
      return { status: 'unavailable', checks: { database: 'down' } };
    }
  }
}
