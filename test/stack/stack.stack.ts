import { migrationStatus } from '../../src/migrations/runner';
import { adminUrl, REPO_MIGRATIONS, withClient } from '../helpers';

/**
 * End-to-end check of the running docker-compose stack, run last by `make demo`:
 * the database is migrated, the API answers over the network, every worker replica is up and
 * holding its connection, and a real bulk move submitted to the api service is executed by the
 * separately running worker processes. Proves the whole one-command sequence, not just its parts.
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

  // Read-only: this suite runs on every `make demo`, so it never changes the seeded deals.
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

  // The composed API/worker boundary: the api service only records the job; a worker container
  // must claim and execute it. Each run creates its own deal (in Globex, under an owner id no other
  // row has), so the seeded deals stay untouched and only that deal matches the filter.
  it('executes a submitted bulk move in a worker process: deal moved, transition and progress persisted', async () => {
    const globex = await withClient(adminUrl(), async (c) => {
      const { rows } = await c.query<{ ws: number; from: number; to: number }>(
        `SELECT w.id::int AS ws,
                min(s.id) FILTER (WHERE s.position = 1)::int AS "from",
                min(s.id) FILTER (WHERE s.position = 2)::int AS "to"
           FROM workspaces w JOIN stages s ON s.workspace_id = w.id WHERE w.name = 'Globex' GROUP BY 1`,
      );
      return rows[0]!;
    });
    const owner = Date.now(); // unique per run; a safe positive integer
    const headers = { 'content-type': 'application/json', 'x-workspace-id': String(globex.ws) };

    const created = await fetch(`${apiUrl}/opportunities`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ name: `stack check ${owner}`, stage_id: globex.from, owner_id: owner, value_cents: 1_000 }),
    });
    expect(created.status).toBe(201);
    const deal = (await created.json()) as { id: number; stage_id: number; version: number };

    const submitted = await fetch(`${apiUrl}/bulk-moves`, {
      method: 'POST',
      headers: { ...headers, 'idempotency-key': `stack-check-move-${owner}` },
      body: JSON.stringify({ destination_stage_id: globex.to, filters: { owner_ids: [owner] } }),
    });
    expect(submitted.status).toBe(202);
    const handle = (await submitted.json()) as { job_id: number; status: string; total_count: number };
    expect(handle).toMatchObject({ status: 'queued', total_count: 1 });

    // Bounded wait: a worker polls every second and the job is one item. 20 s leaves room for a
    // slow machine without hiding a worker that never runs.
    type Progress = Record<string, unknown> & { status: string };
    const deadline = Date.now() + 20_000;
    let progress: Progress;
    for (;;) {
      const res = await fetch(`${apiUrl}/bulk-moves/${handle.job_id}`, { headers });
      expect(res.status).toBe(200);
      progress = (await res.json()) as Progress;
      if (progress.status === 'completed' || progress.status === 'failed') break;
      if (Date.now() > deadline) {
        throw new Error(`no worker completed job ${handle.job_id} within 20 s; last progress: ${JSON.stringify(progress)}`);
      }
      await new Promise((r) => setTimeout(r, 200));
    }
    expect(progress).toMatchObject({
      status: 'completed',
      health: 'completed',
      total: 1,
      moved: 1,
      skipped: 0,
      failed: 0,
      pending: 0,
      attempts: 0,
      last_error: null,
      lease_expires_at: null,
    });
    // started_at is written only by a worker's claim: the api service never claims jobs.
    expect(progress.started_at).not.toBeNull();

    const items = await fetch(`${apiUrl}/bulk-moves/${handle.job_id}/items`, { headers });
    expect(await items.json()).toMatchObject({
      data: [{ seq: 1, opportunity_id: deal.id, status: 'moved', reason: null }],
      next_cursor: null,
    });

    // The deal is in the destination stage, with the version the compare-and-set wrote.
    const page = await fetch(`${apiUrl}/stages/${globex.to}/opportunities?after_id=${deal.id - 1}&limit=1`, { headers });
    expect(((await page.json()) as { data: unknown[] }).data).toEqual([
      expect.objectContaining({ id: deal.id, stage_id: globex.to, version: deal.version + 1 }),
    ]);

    // Exactly one transition, written by the bulk job, from the source to the destination stage.
    const transitions = await withClient(adminUrl(), async (c) => {
      const { rows } = await c.query<{ source: string; job: number | null; from: number; to: number }>(
        `SELECT source, bulk_job_id::int AS job, from_stage_id::int AS "from", to_stage_id::int AS "to"
           FROM stage_transitions WHERE workspace_id = $1 AND opportunity_id = $2`,
        [globex.ws, deal.id],
      );
      return rows;
    });
    expect(transitions).toEqual([{ source: 'bulk', job: handle.job_id, from: globex.from, to: globex.to }]);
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
