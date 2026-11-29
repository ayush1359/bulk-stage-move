import { readdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

/**
 * `make bench-report`: turns benchmark/results/raw/*.json into the Markdown tables used in
 * BENCHMARKS.md (benchmark/results/summary.md). Every cell is median [min–max] over the
 * repetitions of that configuration; nothing is selected or dropped.
 */

const RAW = process.env.BENCH_OUT ?? join('benchmark', 'results', 'raw');

type Json = Record<string, unknown>;
type Run = Json & { scenario: string; variant: string; rep: number; passed: boolean };

function get(obj: unknown, path: string): number | null {
  let cur: unknown = obj;
  for (const key of path.split('.')) {
    if (cur === null || typeof cur !== 'object') return null;
    cur = (cur as Json)[key];
  }
  return typeof cur === 'number' ? cur : null;
}

/** "median [min–max]" of the non-null values, with `scale` applied (e.g. ms → s). */
function cell(runs: Run[], path: string, scale = 1, digits = 0): string {
  const values = runs.map((r) => get(r, path)).filter((v): v is number => v !== null).map((v) => v / scale).sort((a, b) => a - b);
  if (values.length === 0) return '–';
  const f = (v: number) => v.toFixed(digits);
  const median = values[Math.floor((values.length - 1) / 2)]!;
  return values.length === 1 || values[0] === values.at(-1) ? f(median) : `${f(median)} [${f(values[0]!)}–${f(values.at(-1)!)}]`;
}

const sum = (runs: Run[], path: string): number => runs.reduce((n, r) => n + (get(r, path) ?? 0), 0);
const passes = (runs: Run[]): string => `${runs.filter((r) => r.passed).length}/${runs.length}`;

function table(header: string[], rows: string[][]): string {
  return [`| ${header.join(' | ')} |`, `|${header.map(() => '---').join('|')}|`, ...rows.map((r) => `| ${r.join(' | ')} |`)].join('\n');
}

function groups(runs: Run[], scenario: string): [string, Run[]][] {
  const out = new Map<string, Run[]>();
  for (const r of runs.filter((x) => x.scenario === scenario)) out.set(r.variant, [...(out.get(r.variant) ?? []), r]);
  return [...out.entries()];
}

function latency(runs: Run[], prefix: string): string[] {
  return [
    cell(runs, `${prefix}.p50`, 1, 1),
    cell(runs, `${prefix}.p95`, 1, 1),
    cell(runs, `${prefix}.p99`, 1, 1),
    cell(runs, `${prefix}.max`, 1, 1),
    cell(runs, `${prefix}.error_rate`, 0.01, 2) + '%',
    String(sum(runs, `${prefix}.requests`)),
  ];
}

async function main(): Promise<void> {
  const files = (await readdir(RAW)).filter((f) => f.endsWith('.json') && !f.startsWith('environment'));
  const runs: Run[] = [];
  for (const f of files) runs.push(JSON.parse(await readFile(join(RAW, f), 'utf8')) as Run);
  const sections: string[] = [];
  const LAT = ['p50 ms', 'p95 ms', 'p99 ms', 'max ms', 'errors', 'requests'];

  const b1 = groups(runs, 'b1');
  if (b1.length > 0) {
    sections.push('### B1 — Interactive baseline (no bulk job)', table(['Workspace', ...LAT, 'Runs pass'], b1.map(([v, rs]) => [v.toUpperCase(), ...latency(rs, `load.window.${v}`), passes(rs)])));
  }

  const jobCols = (rs: Run[], p = 'job'): string[] => [
    cell(rs, `${p}.submit_ms`),
    cell(rs, `${p}.queue_wait_ms`),
    cell(rs, `${p}.first_progress_ms`),
    cell(rs, `${p}.exec_ms`, 1000, 1),
    cell(rs, `${p}.rows_per_sec`),
    cell(rs, `${p}.chunks.chunks`),
    cell(rs, `${p}.chunks.ms.p50`),
    cell(rs, `${p}.chunks.ms.p95`),
    cell(rs, `${p}.final_chunk_to_completion_ms`),
  ];
  const JOB = ['Submit ms', 'Queue wait ms', 'First progress ms', 'Exec s', 'Rows/s', 'Chunks', 'Chunk p50 ms', 'Chunk p95 ms', 'Last chunk → completed ms'];

  const b2 = groups(runs, 'b2');
  if (b2.length > 0) {
    sections.push(
      '### B2 — 50,000-deal bulk move (2 workers, chunk 500, 2,000 rows/s)',
      table(['Config', ...JOB, 'Moved', 'Runs pass'], b2.map(([v, rs]) => [v, ...jobCols(rs), cell(rs, 'job.outcome.moved'), passes(rs)])),
      table(
        ['Config', 'WAL MB', 'HOT ratio bulk_jobs', 'HOT ratio bulk_job_items', 'HOT ratio opportunities'],
        b2.map(([v, rs]) => [v, cell(rs, 'db.wal_bytes', 1_048_576, 0), cell(rs, 'db.hot.bulk_jobs.hot_ratio', 1, 3), cell(rs, 'db.hot.bulk_job_items.hot_ratio', 1, 3), cell(rs, 'db.hot.opportunities.hot_ratio', 1, 3)]),
      ),
    );
  }

  const sub = runs.filter((r) => r.scenario === 'b2-submit');
  if (sub.length > 0) {
    const order = (v: string) => ['small', 'medium', 'full'].indexOf(v.split('-')[0]!) * 10 + ['idle', 'load', 'concurrent-2', 'concurrent-4'].indexOf(v.split('-').slice(1).join('-'));
    const rows = groups(runs, 'b2-submit').sort((a, b) => order(a[0]) - order(b[0])).map(([v, rs]) => {
      const all = rs.flatMap((r) => (r.submit_ms as number[]) ?? []).sort((a, b) => a - b);
      const q = (p: number) => all[Math.min(all.length - 1, Math.ceil((p / 100) * all.length) - 1)];
      const [size, ...mode] = v.split('-');
      return [size!, String(get(rs[0], 'targets')), mode.join('-'), String(all.length), String(q(50)), String(q(95)), String(all.at(-1)), passes(rs)];
    });
    sections.push('### B2 — Submission latency (POST /bulk-moves, client send to 202; workers stopped)', table(['Target', 'Deals', 'Mode', 'Submissions', 'p50 ms', 'p95 ms', 'max ms', 'Runs pass'], rows));
  }

  const interference: string[][] = [];
  for (const [label, scenario, variant, ws] of [
    ['No bulk job', 'b1', 'w1', 'w1'],
    ['W1 job running (B3)', 'b3', 'w1-load', 'w1'],
    ['No bulk job', 'b1', 'w2', 'w2'],
    ['W1 job running (B4)', 'b4', 'w2-load', 'w2'],
  ] as const) {
    const rs = runs.filter((r) => r.scenario === scenario && r.variant === variant);
    if (rs.length > 0) interference.push([label, ws.toUpperCase(), ...latency(rs, `load.window.${ws}`), cell(rs, `load.window.${ws}.outcomes.503_busy_retry`), scenario === 'b1' ? '–' : cell(rs, 'job.rows_per_sec'), passes(rs)]);
  }
  if (interference.length > 0) {
    sections.push('### B3 / B4 — Same-workspace vs cross-workspace interference', table(['Scenario', 'Load on', ...LAT, '503 busy_retry', 'Bulk rows/s', 'Runs pass'], interference));
  }

  const b5 = groups(runs, 'b5').sort((a, b) => Number(a[0].split('-')[1]) - Number(b[0].split('-')[1]));
  if (b5.length > 0) {
    sections.push(
      '### B5 — Chunk-size sweep (2 workers, 2,000 rows/s, load on W1 and W2 at once)',
      table(
        ['Chunk', 'Exec s', 'Rows/s', 'Chunk p50 ms', 'Chunk p95 ms', 'W1 p95', 'W1 p99', 'W2 p95', 'W2 p99', 'W1 503s', 'Lock-timeout retries', 'Lock-wait samples', 'Runs pass'],
        b5.map(([v, rs]) => [
          v.split('-')[1]!,
          cell(rs, 'job.exec_ms', 1000, 1),
          cell(rs, 'job.rows_per_sec'),
          cell(rs, 'job.chunks.ms.p50'),
          cell(rs, 'job.chunks.ms.p95'),
          cell(rs, 'load.window.w1.p95', 1, 1),
          cell(rs, 'load.window.w1.p99', 1, 1),
          cell(rs, 'load.window.w2.p95', 1, 1),
          cell(rs, 'load.window.w2.p99', 1, 1),
          cell(rs, 'load.window.w1.outcomes.503_busy_retry'),
          cell(rs, 'job.chunks.retries.55P03'),
          cell(rs, 'db.activity.waits.Lock'),
          passes(rs),
        ]),
      ),
    );
  }

  const b6 = groups(runs, 'b6');
  if (b6.length > 0) {
    sections.push(
      '### B6 — Worker sweep (50k in W1 + whole-workspace jobs in W3–W6, 65,500 deals; load on W2)',
      table(
        ['Workers', 'Pacing', 'Makespan s', 'Aggregate rows/s', 'W1 exec s', 'W1 rows/s', 'W2 p95', 'W2 p99', 'W2 errors', 'W2 requests in window', 'Peak worker conns', 'Peak API conns', 'Lock waits', 'LWLock waits', 'IO waits', 'Runs pass'],
        b6.map(([v, rs]) => {
          const [, workers, , pacing] = v.split('-');
          return [
            workers!,
            pacing!,
            cell(rs, 'makespan_ms', 1000, 1),
            cell(rs, 'aggregate_rows_per_sec'),
            cell(rs, 'jobs.W1.exec_ms', 1000, 1),
            cell(rs, 'jobs.W1.rows_per_sec'),
            cell(rs, 'load.window.w2.p95', 1, 1),
            cell(rs, 'load.window.w2.p99', 1, 1),
            cell(rs, 'load.window.w2.error_rate', 0.01, 2) + '%',
            String(sum(rs, 'load.window.w2.requests')),
            cell(rs, 'db.activity.peakConnections.bsm-worker'),
            cell(rs, 'db.activity.peakConnections.bsm-api'),
            cell(rs, 'db.activity.waits.Lock'),
            cell(rs, 'db.activity.waits.LWLock'),
            cell(rs, 'db.activity.waits.IO'),
            passes(rs),
          ];
        }),
      ),
    );
  }

  const recovery = [...groups(runs, 'b7'), ...groups(runs, 'b8')];
  if (recovery.length > 0) {
    sections.push(
      '### B7 / B8 — Kill and resume (signal at moved_count ≥ 30,000)',
      table(
        ['Signal', 'Moved at signal', 'Moved after session ended', 'Signal → session ended ms', 'Signal → new lease ms', 'Attempts', 'Exec s', 'Wall s', 'Moved', 'Runs pass'],
        recovery.map(([v, rs]) => [
          v.toUpperCase(),
          cell(rs, 'moved_at_signal'),
          cell(rs, 'moved_after_session_ended'),
          cell(rs, 'signal_to_session_end_ms'),
          cell(rs, 'signal_to_reclaim_ms'),
          cell(rs, 'job.attempts'),
          cell(rs, 'job.exec_ms', 1000, 1),
          cell(rs, 'job.wall_ms', 1000, 1),
          cell(rs, 'job.outcome.moved'),
          passes(rs),
        ]),
      ),
    );
  }

  const scenarios = [...new Set(runs.map((r) => r.scenario))].sort();
  sections.push(
    '### Correctness after every run',
    table(
      ['Scenario', 'Runs', 'Invariant violations', 'Unexpected workspace changes', 'Stage-count mismatches', 'All checks pass'],
      scenarios.map((s) => {
        const rs = runs.filter((r) => r.scenario === s);
        const count = (path: string) => rs.reduce((n, r) => n + ((((r.db as Json | undefined)?.[path] as unknown[]) ?? []).length), 0);
        return [s, String(rs.length), String(count('invariant_violations')), String(count('unexpected_changes')), String(count('stage_arithmetic_mismatches')), passes(rs)];
      }),
    ),
  );

  const markdown = `${sections.join('\n\n')}\n`;
  await writeFile(join(RAW, '..', 'summary.md'), markdown);
  console.log(markdown);
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
