import { type INestApplication } from '@nestjs/common';
import { type Server } from 'node:http';
import { type AddressInfo } from 'node:net';
import { createApiApp } from '../src/api/api.module';
import { JsonLogger } from '../src/common/logger';
import { createScratchDb, type ScratchDb, testConfig, UNREACHABLE_DB_URL } from './helpers';

async function boot(databaseUrl: string): Promise<{ app: INestApplication; base: string }> {
  const config = testConfig('api', { DATABASE_URL: databaseUrl, DB_CONNECT_TIMEOUT_MS: '1000' });
  const app = await createApiApp(config, new JsonLogger('api', 'test', 'fatal'));
  // Port 0 on loopback: the OS picks a free port, so parallel test files never collide.
  await app.listen(0, '127.0.0.1');
  const { port } = (app.getHttpServer() as Server).address() as AddressInfo;
  return { app, base: `http://127.0.0.1:${port}` };
}

describe('API (in-process)', () => {
  let db: ScratchDb;
  beforeAll(async () => {
    db = await createScratchDb();
  });
  afterAll(() => db.drop());

  describe('with a reachable database', () => {
    let app: INestApplication;
    let base: string;
    beforeAll(async () => ({ app, base } = await boot(db.url)));
    afterAll(() => app.close());

    it('GET /health reports liveness', async () => {
      const res = await fetch(`${base}/health`);
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({ status: 'ok' });
    });

    it('GET /health/ready reports the database as up', async () => {
      const res = await fetch(`${base}/health/ready`);
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({ status: 'ok', checks: { database: 'up' } });
    });

    it('returns 404 for unknown routes', async () => {
      expect((await fetch(`${base}/nope`)).status).toBe(404);
    });
  });

  describe('with an unreachable database', () => {
    let app: INestApplication;
    let base: string;
    beforeAll(async () => ({ app, base } = await boot(UNREACHABLE_DB_URL)));
    afterAll(() => app.close());

    it('stays live but reports not-ready with 503', async () => {
      expect((await fetch(`${base}/health`)).status).toBe(200);
      const res = await fetch(`${base}/health/ready`);
      expect(res.status).toBe(503);
      expect(await res.json()).toEqual({ status: 'unavailable', checks: { database: 'down' } });
    });
  });
});
