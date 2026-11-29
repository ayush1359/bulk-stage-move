// Interactive load (Section 14): 70% "list a stage page", 30% "move one deal", per workspace, at a
// constant arrival rate. Open model: k6 starts iterations on schedule whatever the latency, so a
// slow server cannot slow the arrivals and hide its latency (late starts appear as
// dropped_iterations). Runs in the grafana/k6 container on the benchmark network.
//
// Input: /data/targets.json = [{ label, workspace, stages: [ids], deals: [ids] }]
// Env:   RATE (req/s per workspace), DURATION (e.g. "30s"), API (base URL),
//        MOVE_SHARE (default 0.3; 0 for a read-only warm-up that leaves the data untouched)
// Output: /data/summary.json, written by handleSummary.
import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

const targets = JSON.parse(open('/data/targets.json'));
const API = __ENV.API || 'http://api:3000';
const RATE = Number(__ENV.RATE || 50);
const DURATION = __ENV.DURATION || '30s';
const MOVE_SHARE = __ENV.MOVE_SHARE === undefined ? 0.3 : Number(__ENV.MOVE_SHARE);

const metrics = {};
for (const t of targets) {
  metrics[t.label] = {
    all: new Trend(`lat_${t.label}_all`, true),
    list: new Trend(`lat_${t.label}_list`, true),
    move: new Trend(`lat_${t.label}_move`, true),
    ok: new Counter(`n_${t.label}_2xx`),
    busy: new Counter(`n_${t.label}_503_busy_retry`),
    client: new Counter(`n_${t.label}_4xx`),
    server: new Counter(`n_${t.label}_5xx_other`),
    timeout: new Counter(`n_${t.label}_timeout_or_network`),
  };
}

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['count', 'avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
  scenarios: Object.fromEntries(
    targets.map((t) => [
      t.label,
      {
        executor: 'constant-arrival-rate',
        rate: RATE,
        timeUnit: '1s',
        duration: DURATION,
        preAllocatedVUs: 50,
        maxVUs: 400,
        exec: 'interactive',
        env: { LABEL: t.label },
      },
    ]),
  ),
};

const byLabel = Object.fromEntries(targets.map((t) => [t.label, t]));
const pick = (list) => list[Math.floor(Math.random() * list.length)];

export function interactive() {
  const t = byLabel[__ENV.LABEL];
  const m = metrics[t.label];
  const headers = { 'X-Workspace-Id': String(t.workspace), 'Content-Type': 'application/json' };
  const params = { headers, timeout: '5s' };
  let res;
  let kind;
  if (Math.random() >= MOVE_SHARE) {
    kind = 'list';
    res = http.get(`${API}/stages/${pick(t.stages)}/opportunities?limit=50&after_id=${pick(t.deals)}`, params);
  } else {
    kind = 'move';
    res = http.post(`${API}/opportunities/${pick(t.deals)}/move`, JSON.stringify({ to_stage_id: pick(t.stages) }), params);
  }
  if (res.status === 0) {
    m.timeout.add(1);
    return;
  }
  m.all.add(res.timings.duration);
  m[kind].add(res.timings.duration);
  if (res.status >= 200 && res.status < 300) m.ok.add(1);
  else if (res.status === 503) m.busy.add(1);
  else if (res.status < 500) m.client.add(1);
  else m.server.add(1);
}

export function handleSummary(data) {
  const out = { rate_per_workspace: RATE, duration: DURATION, move_share: MOVE_SHARE, workspaces: {} };
  const value = (name, field) => (data.metrics[name] ? data.metrics[name].values[field] : 0);
  for (const t of targets) {
    const l = t.label;
    const trend = (n) => ({
      count: value(n, 'count'),
      p50: value(n, 'med'),
      p95: value(n, 'p(95)'),
      p99: value(n, 'p(99)'),
      max: value(n, 'max'),
      avg: value(n, 'avg'),
    });
    out.workspaces[l] = {
      all: trend(`lat_${l}_all`),
      list: trend(`lat_${l}_list`),
      move: trend(`lat_${l}_move`),
      outcomes: {
        ok: value(`n_${l}_2xx`, 'count'),
        busy_retry_503: value(`n_${l}_503_busy_retry`, 'count'),
        client_4xx: value(`n_${l}_4xx`, 'count'),
        server_5xx: value(`n_${l}_5xx_other`, 'count'),
        timeout_or_network: value(`n_${l}_timeout_or_network`, 'count'),
      },
    };
  }
  out.dropped_iterations = value('dropped_iterations', 'count');
  out.iterations = value('iterations', 'count');
  return { '/data/summary.json': JSON.stringify(out, null, 2) };
}
