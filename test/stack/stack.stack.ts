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

  // Read-only: this suite runs on every `make demo`, so it must not change the seeded data.
  it('serves the seeded workspaces through the Part 1 API, isolated from each other', async () => {
    const ids = await withClient(adminUrl(), async (c) => {
      const { rows } = await c.query<{ name: string; ws: number; stage: number }>(
        `SELECT w.name, w.id::int AS ws, min(s.id)::int AS stage
           FROM workspaces w JOIN stages s ON s.workspace_id = w.id AND s.position = 1
          WHERE w.name IN ('Acme Corp', 'Globex') GROUP BY 1, 2`,
      );
      return Object.fromEntries(rows.map((r) => [r.name, r]));
    });
    const acme = ids['Acme Corp']!;
    const globex = ids['Globex']!;
    const list = (stage: number, workspace?: number) =>
      fetch(`${apiUrl}/stages/${stage}/opportunities?limit=2`, {
        headers: workspace ? { 'x-workspace-id': String(workspace) } : {},
      });

    const own = await list(acme.stage, acme.ws);
    expect(own.status).toBe(200);
    // Shape only: manual moves in the dev database may change how many deals the stage holds.
    const page = (await own.json()) as { data: { stage_id: number }[]; next_cursor: number | null };
    expect(page.data.length).toBeLessThanOrEqual(2);
    expect(page.data.every((o) => o.stage_id === acme.stage)).toBe(true);

    const foreign = await list(acme.stage, globex.ws);
    expect(foreign.status).toBe(404);
    expect(((await foreign.json()) as { error: { code: string } }).error.code).toBe('stage_not_found');

    expect((await list(acme.stage)).status).toBe(400);
  });

  // A zero-target submission under a fixed key: the first demo run creates a completed job,
  // every later run (new processes, same database) must replay it.
  it('accepts a bulk submission and replays it idempotently across runs', async () => {
    const acme = await withClient(adminUrl(), async (c) => {
      const { rows } = await c.query<{ ws: number; stage: number }>(
        `SELECT w.id::int AS ws, min(s.id)::int AS stage FROM workspaces w
           JOIN stages s ON s.workspace_id = w.id WHERE w.name = 'Acme Corp' GROUP BY 1`,
      );
      return rows[0]!;
    });
    const post = () =>
      fetch(`${apiUrl}/bulk-moves`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-workspace-id': String(acme.ws),
          'idempotency-key': 'stack-check-zero-targets',
        },
        body: JSON.stringify({ destination_stage_id: acme.stage, filters: { owner_ids: [999_999] } }),
      });
    const first = await post();
    const second = await post();
    expect([first.status, second.status]).toEqual([202, 202]);
    expect(second.headers.get('idempotent-replayed')).toBe('true');
    const [a, b] = (await Promise.all([first.json(), second.json()])) as { job_id: number; status: string }[];
    expect(b).toEqual(a);
    expect(a?.status).toBe('completed');

    // Progress and items for that job, through the live API (read-only).
    const headers = { 'x-workspace-id': String(acme.ws) };
    const progress = await fetch(`${apiUrl}/bulk-moves/${a!.job_id}`, { headers });
    expect(progress.status).toBe(200);
    expect(await progress.json()).toMatchObject({
      job_id: a!.job_id,
      status: 'completed',
      health: 'completed',
      total: 0,
      pending: 0,
      percent_complete: 100,
    });
    const items = await fetch(`${apiUrl}/bulk-moves/${a!.job_id}/items`, { headers });
    expect(await items.json()).toEqual({ data: [], next_cursor: null });
  });
});
