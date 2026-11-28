import { migrationStatus } from '../../src/migrations/runner';
import { adminUrl, REPO_MIGRATIONS, withClient } from '../helpers';

/**
 * End-to-end check of the running docker-compose stack, run last by `make demo`:
 * the database is migrated, the API answers over the network, and every worker replica is up
 * and holding its connection. Proves the whole one-command sequence, not just its parts.
 */
const apiUrl = process.env.STACK_API_URL;
const expectedWorkers = Number(process.env.EXPECTED_WORKERS ?? '2');

describe('running stack', () => {
  beforeAll(() => {
    if (!apiUrl) throw new Error('STACK_API_URL is required (run via `make test-stack`)');
  });

  it('has applied every repository migration', async () => {
    const status = await withClient(adminUrl(), (c) => migrationStatus(c, REPO_MIGRATIONS));
    expect(status.pending).toEqual([]);
  });

  it('serves liveness and readiness from the api service', async () => {
    const live = await fetch(`${apiUrl}/health`);
    expect(live.status).toBe(200);
    const ready = await fetch(`${apiUrl}/health/ready`);
    expect(ready.status).toBe(200);
    expect(await ready.json()).toEqual({ status: 'ok', checks: { database: 'up' } });
  });

  it(`runs ${expectedWorkers} worker replicas, each holding exactly one connection`, async () => {
    const rows = await withClient(adminUrl(), async (c) => {
      const res = await c.query<{ app: string; n: number }>(
        `SELECT application_name AS app, count(*)::int AS n
           FROM pg_stat_activity
          WHERE datname = current_database() AND application_name LIKE 'bsm-worker:%'
          GROUP BY 1 ORDER BY 1`,
      );
      return res.rows;
    });
    expect(rows).toHaveLength(expectedWorkers);
    expect(rows.every((r) => r.n === 1)).toBe(true);
  });
});
