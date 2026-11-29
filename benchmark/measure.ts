import { type Client } from 'pg';
import { BENCH_DB, connect, urlFor } from './bench-db';

/** Database-side measurements taken around a run. All read the benchmark database only. */

export async function walLsn(db: Client): Promise<string> {
  const { rows } = await db.query<{ lsn: string }>('SELECT pg_current_wal_lsn()::text AS lsn');
  return rows[0]!.lsn;
}

export async function walBytesSince(db: Client, lsn: string): Promise<number> {
  const { rows } = await db.query<{ bytes: string }>('SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn) AS bytes', [lsn]);
  return Number(rows[0]!.bytes);
}

export type TableUpdates = Record<string, { updates: number; hot: number }>;

/** Cumulative UPDATE and HOT-update counts per table (diff two of these for a run). */
export async function tableUpdates(db: Client): Promise<TableUpdates> {
  const { rows } = await db.query<{ relname: string; n_tup_upd: string; n_tup_hot_upd: string }>(
    `SELECT relname, n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables
      WHERE relname IN ('opportunities', 'bulk_jobs', 'bulk_job_items', 'stage_transitions')`,
  );
  return Object.fromEntries(rows.map((r) => [r.relname, { updates: Number(r.n_tup_upd), hot: Number(r.n_tup_hot_upd) }]));
}

export function hotRatios(before: TableUpdates, after: TableUpdates): Record<string, { updates: number; hot_ratio: number | null }> {
  return Object.fromEntries(
    Object.entries(after).map(([table, a]) => {
      const updates = a.updates - (before[table]?.updates ?? 0);
      const hot = a.hot - (before[table]?.hot ?? 0);
      return [table, { updates, hot_ratio: updates === 0 ? null : Math.round((hot / updates) * 1000) / 1000 }];
    }),
  );
}

export interface ActivitySample {
  samples: number;
  /** Peak connections per application_name prefix (bsm-api, bsm-api-submission, bsm-worker). */
  peakConnections: Record<string, number>;
  /** Over all samples: how often an active application backend was waiting, by wait_event_type. */
  waits: Record<string, number>;
  /** Over all samples: active application backends seen (the denominator for `waits`). */
  activeBackends: number;
}

/**
 * Samples pg_stat_activity of the benchmark database every `everyMs` on its own connection, until
 * stop() is called (Section 14: Lock = row waits, LWLock = WAL/buffer/B-tree, IO = disk).
 */
export async function sampleActivity(everyMs = 100): Promise<{ stop: () => Promise<ActivitySample> }> {
  const db = await connect(urlFor(BENCH_DB));
  const result: ActivitySample = {
    samples: 0,
    peakConnections: { 'bsm-api': 0, 'bsm-api-submission': 0, 'bsm-worker': 0 },
    waits: { Lock: 0, LWLock: 0, IO: 0, Client: 0, IPC: 0, 'CPU/none': 0 },
    activeBackends: 0,
  };
  let running = true;
  const loop = (async () => {
    while (running) {
      const { rows } = await db.query<{ app: string; n: number; active: number }>(
        `SELECT split_part(application_name, ':', 1) AS app, count(*)::int AS n,
                count(*) FILTER (WHERE state = 'active')::int AS active
           FROM pg_stat_activity WHERE datname = current_database() AND application_name LIKE 'bsm-%'
            AND application_name <> 'bsm-bench-tool' GROUP BY 1`,
      );
      const waits = await db.query<{ wait: string; n: number }>(
        `SELECT coalesce(wait_event_type, 'CPU/none') AS wait, count(*)::int AS n FROM pg_stat_activity
          WHERE datname = current_database() AND application_name LIKE 'bsm-%' AND application_name <> 'bsm-bench-tool'
            AND state = 'active' GROUP BY 1`,
      );
      result.samples += 1;
      for (const r of rows) {
        result.peakConnections[r.app] = Math.max(result.peakConnections[r.app] ?? 0, r.n);
        result.activeBackends += r.active;
      }
      for (const w of waits.rows) result.waits[w.wait] = (result.waits[w.wait] ?? 0) + w.n;
      await new Promise((r) => setTimeout(r, everyMs));
    }
  })();
  return {
    stop: async () => {
      running = false;
      await loop;
      await db.end();
      return result;
    },
  };
}

/** md5 over (id, stage_id, version) of each workspace's opportunities (Section 14 B8). */
export async function workspaceHashes(db: Client): Promise<Record<string, string>> {
  const { rows } = await db.query<{ name: string; md5: string }>(
    `SELECT w.name, md5(string_agg(o.id || ':' || o.stage_id || ':' || o.version, ',' ORDER BY o.id)) AS md5
       FROM workspaces w JOIN opportunities o ON o.workspace_id = w.id GROUP BY w.name ORDER BY w.name`,
  );
  return Object.fromEntries(rows.map((r) => [r.name, r.md5]));
}

export async function stageCounts(db: Client): Promise<Record<string, number>> {
  const { rows } = await db.query<{ stage: string; n: number }>('SELECT stage_id AS stage, count(*)::int AS n FROM opportunities GROUP BY 1');
  return Object.fromEntries(rows.map((r) => [r.stage, r.n]));
}

/**
 * Stage-count arithmetic: every stage change writes a transition, so for each stage, the count
 * after a run minus the count before must equal the transitions into it minus those out of it,
 * over the transitions written since `sinceTransitionId`. Returns the stages that disagree.
 */
export async function stageArithmetic(
  db: Client,
  before: Record<string, number>,
  sinceTransitionId: number,
): Promise<{ stage: string; before: number; after: number; net_transitions: number }[]> {
  const after = await stageCounts(db);
  const { rows } = await db.query<{ stage: string; net: number }>(
    `SELECT stage, sum(d)::int AS net FROM (
       SELECT to_stage_id AS stage, 1 AS d FROM stage_transitions WHERE id > $1
       UNION ALL SELECT from_stage_id, -1 FROM stage_transitions WHERE id > $1) x GROUP BY stage`,
    [sinceTransitionId],
  );
  const net = Object.fromEntries(rows.map((r) => [String(r.stage), r.net]));
  const stages = new Set([...Object.keys(before), ...Object.keys(after), ...Object.keys(net)]);
  return [...stages]
    .map((stage) => ({ stage, before: before[stage] ?? 0, after: after[stage] ?? 0, net_transitions: net[stage] ?? 0 }))
    .filter((s) => s.after - s.before !== s.net_transitions);
}

export async function lastTransitionId(db: Client): Promise<number> {
  const { rows } = await db.query<{ id: string | null }>('SELECT max(id) AS id FROM stage_transitions');
  return Number(rows[0]!.id ?? 0);
}

export function percentile(values: number[], p: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)]!;
}
