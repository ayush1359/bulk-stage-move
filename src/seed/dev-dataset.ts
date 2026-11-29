import { type ClientBase } from 'pg';
import { type SeedStep } from './seed';

/**
 * Small development dataset: two workspaces with their own pipelines and a few deals each, enough
 * to exercise all Part 1 endpoints and workspace isolation by hand. Not the benchmark dataset (benchmark/dataset.ts).
 *
 * Rows are identified by stable natural keys, never by forced ids: workspace name, stage
 * (workspace, position), opportunity (workspace, name). Each step inserts only what is missing,
 * in a fixed order, so a clean database always gets the same ids (workspaces 1 and 2, ...) and a
 * re-run inserts nothing. Identity sequences are never touched, so API-created rows cannot collide.
 */

interface WorkspaceSpec {
  name: string;
  stages: string[];
  owners: number[];
  deals: number;
}

export const DEV_WORKSPACES: readonly WorkspaceSpec[] = [
  {
    name: 'Acme Corp',
    stages: ['Lead', 'Qualified', 'Proposal', 'Negotiation', 'Closed Won', 'Closed Lost'],
    owners: [101, 102, 103, 104],
    deals: 24,
  },
  {
    name: 'Globex',
    stages: ['New', 'Contacted', 'Demo', 'Closed'],
    owners: [201, 202],
    deals: 8,
  },
];

const STATUS_CYCLE = ['open', 'open', 'open', 'won', 'open', 'lost', 'open', 'abandoned'] as const;
const EPOCH = Date.UTC(2025, 6, 1); // 2025-07-01T00:00:00Z
const DAY_MS = 86_400_000;

/** Deterministic deal attributes: spread over stages, owners, statuses, values and dates. */
export function devDeals(ws: WorkspaceSpec): {
  name: string;
  position: number;
  owner: number;
  status: string;
  value: number;
  created: Date;
}[] {
  return Array.from({ length: ws.deals }, (_, i) => ({
    name: `${ws.name} deal ${String(i + 1).padStart(3, '0')}`,
    position: (i % ws.stages.length) + 1,
    owner: ws.owners[i % ws.owners.length] ?? 0,
    status: STATUS_CYCLE[i % STATUS_CYCLE.length] ?? 'open',
    value: 50_000 + ((i * 37_500) % 1_000_000),
    created: new Date(EPOCH + i * 9 * DAY_MS),
  }));
}

/** Arbitrary constant for the seed's transaction-scoped advisory lock. */
const SEED_LOCK_KEY = 7_204_351_902;

async function workspaceId(client: ClientBase, name: string): Promise<string | undefined> {
  const { rows } = await client.query<{ id: string }>(
    'SELECT id FROM workspaces WHERE name = $1 ORDER BY id LIMIT 1',
    [name],
  );
  return rows[0]?.id;
}

export const DEV_SEED_STEPS: readonly SeedStep[] = [
  {
    name: 'workspaces',
    async run(client) {
      // Workspace names are not unique in the schema; the lock makes look-up-then-insert safe.
      await client.query('SELECT pg_advisory_xact_lock($1)', [SEED_LOCK_KEY]);
      let inserted = 0;
      for (const ws of DEV_WORKSPACES) {
        if (await workspaceId(client, ws.name)) continue;
        await client.query('INSERT INTO workspaces (name) VALUES ($1)', [ws.name]);
        inserted += 1;
      }
      return inserted;
    },
  },
  {
    name: 'stages',
    async run(client) {
      let inserted = 0;
      for (const ws of DEV_WORKSPACES) {
        const { rowCount } = await client.query(
          `INSERT INTO stages (workspace_id, name, position)
           SELECT $1, s.name, s.position
             FROM unnest($2::text[]) WITH ORDINALITY AS s(name, position)
            ORDER BY s.position
           ON CONFLICT (workspace_id, position) DO NOTHING`,
          [await workspaceId(client, ws.name), ws.stages],
        );
        inserted += rowCount ?? 0;
      }
      return inserted;
    },
  },
  {
    name: 'opportunities',
    async run(client) {
      let inserted = 0;
      for (const ws of DEV_WORKSPACES) {
        const deals = devDeals(ws);
        const { rowCount } = await client.query(
          `INSERT INTO opportunities
                  (workspace_id, stage_id, owner_id, name, value_cents, status, created_at, updated_at)
           SELECT $1, st.id, d.owner, d.name, d.value, d.status, d.created, d.created
             FROM unnest($2::text[], $3::int[], $4::bigint[], $5::text[], $6::bigint[], $7::timestamptz[])
                  WITH ORDINALITY AS d(name, position, owner, status, value, created, ord)
             JOIN stages st ON st.workspace_id = $1 AND st.position = d.position
            WHERE NOT EXISTS (SELECT 1 FROM opportunities o WHERE o.workspace_id = $1 AND o.name = d.name)
            ORDER BY d.ord`,
          [
            await workspaceId(client, ws.name),
            deals.map((d) => d.name),
            deals.map((d) => d.position),
            deals.map((d) => d.owner),
            deals.map((d) => d.status),
            deals.map((d) => d.value),
            deals.map((d) => d.created),
          ],
        );
        inserted += rowCount ?? 0;
      }
      return inserted;
    },
  },
];
