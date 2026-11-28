import { type INestApplication } from '@nestjs/common';
import { startApi } from './api-harness';
import { createScratchDb, type ScratchDb, UNREACHABLE_DB_URL } from './helpers';

const boot = startApi;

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
