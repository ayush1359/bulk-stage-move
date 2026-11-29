import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { type Client } from 'pg';
import { loadIds } from './dataset';
import { percentile } from './measure';
import { NETWORK, ROOT, run } from './stack';

/** k6 2.4.0, pinned by digest (Section 14 names k6's constant-arrival-rate executor). */
export const K6_IMAGE = 'grafana/k6@sha256:3d8e5c7f1d53ec59408c2ffbd9943602a0985ffcbd4a2430ec00f3ffca89796e';

export interface LoadTarget {
  label: string;
  workspace: number;
  stages: number[];
  deals: number[];
}

/**
 * What the interactive workload touches in a workspace: all its stages, and up to 5,000 of its
 * deals in a fixed pseudo-random order (md5 of the id), so every run draws from the same set.
 */
export async function loadTarget(db: Client, label: string, workspaceName: string): Promise<LoadTarget> {
  const ids = await loadIds(db);
  const workspace = ids.workspaces[workspaceName];
  if (workspace === undefined) throw new Error(`no workspace ${workspaceName}`);
  const { rows } = await db.query<{ id: string }>(
    'SELECT id FROM opportunities WHERE workspace_id = $1 ORDER BY md5(id::text) LIMIT 5000',
    [workspace],
  );
  return { label, workspace, stages: ids.stages[workspaceName]!, deals: rows.map((r) => Number(r.id)) };
}

export interface LatencyStats {
  count: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
  avg: number;
}

export interface LoadSummary {
  rate_per_workspace: number;
  duration: string;
  move_share: number;
  workspaces: Record<
    string,
    {
      all: LatencyStats;
      list: LatencyStats;
      move: LatencyStats;
      outcomes: { ok: number; busy_retry_503: number; client_4xx: number; server_5xx: number; timeout_or_network: number };
    }
  >;
  dropped_iterations: number;
  iterations: number;
}

/** One k6 sample: a request's latency (lat_<label>_all) or an outcome count (n_<label>_<class>). */
export interface LoadPoint {
  metric: string;
  /** Epoch ms, on the container clock (the same VM clock as PostgreSQL's now()). */
  at: number;
  value: number;
}

export interface LoadResult {
  summary: LoadSummary;
  points: LoadPoint[];
}

/**
 * Runs the k6 interactive workload against the benchmark API (on the compose network) and
 * returns its summary and every per-request sample. Rejects if k6 fails or writes no summary.
 */
export async function runLoad(
  targets: LoadTarget[],
  options: { ratePerSec: number; durationSec: number; moveShare?: number },
): Promise<LoadResult> {
  const dir = await mkdtemp(join(tmpdir(), 'bsm-k6-'));
  try {
    await writeFile(join(dir, 'targets.json'), JSON.stringify(targets));
    await writeFile(join(dir, 'interactive.js'), await readFile(join(ROOT, 'benchmark/k6/interactive.js')));
    await run('docker', [
      'run', '--rm', '--network', NETWORK, '-v', `${dir}:/data`,
      '-e', `RATE=${options.ratePerSec}`, '-e', `DURATION=${options.durationSec}s`, '-e', 'API=http://api:3000',
      '-e', `MOVE_SHARE=${options.moveShare ?? 0.3}`,
      K6_IMAGE, 'run', '--quiet', '--no-usage-report', '--out', 'json=/data/points.json', '/data/interactive.js',
    ]);
    const summary = JSON.parse(await readFile(join(dir, 'summary.json'), 'utf8')) as LoadSummary;
    const points: LoadPoint[] = [];
    for (const line of (await readFile(join(dir, 'points.json'), 'utf8')).split('\n')) {
      if (!line.includes('"Point"')) continue;
      const p = JSON.parse(line) as { metric: string; data: { time: string; value: number } };
      if (p.metric.startsWith('lat_') || p.metric.startsWith('n_')) points.push({ metric: p.metric, at: Date.parse(p.data.time), value: p.data.value });
    }
    return { summary, points };
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

/** An error rate for a workspace's share of a load run (non-2xx and timeouts over all requests). */
export function errorRate(w: LoadSummary['workspaces'][string]): number {
  const o = w.outcomes;
  const total = o.ok + o.busy_retry_503 + o.client_4xx + o.server_5xx + o.timeout_or_network;
  return total === 0 ? 0 : (total - o.ok) / total;
}

export interface WindowStats {
  from: string;
  to: string;
  requests: number;
  achieved_rps: number;
  p50: number | null;
  p95: number | null;
  p99: number | null;
  max: number | null;
  list_p99: number | null;
  move_p99: number | null;
  error_rate: number;
  outcomes: Record<string, number>;
}

/**
 * Latency and errors of one workspace's requests completed within [from, to]: the window in
 * which bulk work was actually running (Section 14), not the whole load run.
 */
export function windowStats(points: LoadPoint[], label: string, from: number, to: number): WindowStats {
  const inside = points.filter((p) => p.at >= from && p.at <= to);
  const latencies = (kind: string) => inside.filter((p) => p.metric === `lat_${label}_${kind}`).map((p) => p.value);
  const all = latencies('all');
  const outcomes: Record<string, number> = { '2xx': 0, '503_busy_retry': 0, '4xx': 0, '5xx_other': 0, timeout_or_network: 0 };
  for (const p of inside.filter((x) => x.metric.startsWith(`n_${label}_`))) {
    const name = p.metric.slice(`n_${label}_`.length);
    outcomes[name] = (outcomes[name] ?? 0) + p.value;
  }
  const total = Object.values(outcomes).reduce((a, b) => a + b, 0);
  const r1 = (v: number | null) => (v === null ? null : Math.round(v * 10) / 10);
  return {
    from: new Date(from).toISOString(),
    to: new Date(to).toISOString(),
    requests: total,
    achieved_rps: to > from ? Math.round((total / ((to - from) / 1000)) * 10) / 10 : 0,
    p50: r1(percentile(all, 50)),
    p95: r1(percentile(all, 95)),
    p99: r1(percentile(all, 99)),
    max: r1(percentile(all, 100)),
    list_p99: r1(percentile(latencies('list'), 99)),
    move_p99: r1(percentile(latencies('move'), 99)),
    error_rate: total === 0 ? 0 : Math.round(((total - (outcomes['2xx'] ?? 0)) / total) * 10_000) / 10_000,
    outcomes,
  };
}
