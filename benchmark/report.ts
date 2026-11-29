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
  return spread(runs.map((r) => get(r, path)).filter((v): v is number => v !== null), scale, digits);
}

/** "median [min–max]" of plain values (lower median for an even count). */
function spread(raw: number[], scale = 1, digits = 0): string {
  const values = raw.map((v) => v / scale).sort((a, b) => a - b);
  if (values.length === 0) return '–';
  const f = (v: number) => v.toFixed(digits);
  const median = values[Math.floor((values.length - 1) / 2)]!;
  return values.length === 1 || values[0] === values.at(-1) ? f(median) : `${f(median)} [${f(values[0]!)}–${f(values.at(-1)!)}]`;
}

const sum = (runs: Run[], path: string): number => runs.reduce((n, r) => n + (get(r, path) ?? 0), 0);
/** Like sum, but '–' when no run recorded the value (older runs lack fields added later). */
const total = (runs: Run[], path: string): string => (runs.some((r) => get(r, path) !== null) ? String(sum(runs, path)) : '–');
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
  const pick = (scenario: string, variant: string) => runs.filter((r) => r.scenario === scenario && r.variant === variant);

  // Summary: one line per headline measurement, every value from paired timestamps of the same run
  // (never a sum of medians). Rows whose runs do not exist say so instead of estimating.
  {
    const rows: string[][] = [];
    const add = (what: string, source: string, rs: Run[], value: (rs: Run[]) => string, note: string) =>
      rows.push([what, source, String(rs.length), rs.length === 0 ? 'unavailable (not run)' : value(rs), note]);
    const e2e = (rs: Run[]) => `${cell(rs, 'job.wall_ms', 1000, 1)} s (${cell(rs, 'job.rows_per_sec')} rows/s during execution)`;
    const tail = (ws: string) => (rs: Run[]) =>
      `p95 ${cell(rs, `load.window.${ws}.p95`, 1, 1)} · p99 ${cell(rs, `load.window.${ws}.p99`, 1, 1)} ms; ${sum(rs, `load.window.${ws}.requests`)} requests, ${sum(rs, `load.window.${ws}.outcomes.503_busy_retry`)} × 503`;
    const submits = (rs: Run[]) => `${spread(rs.flatMap((r) => (r.submit_ms as number[]) ?? []))} ms`;
    add('50k move, paced (2,000 rows/s): created → finished', 'b2 baseline', pick('b2', 'baseline'), e2e, 'Pacing-bound: the rate is the pacing cap');
    add('50k move, unpaced: created → finished', 'b2-unpaced alone', pick('b2-unpaced', 'alone'), e2e, 'No interactive load; one job on one worker');
    add('50k move, unpaced, same-workspace load: created → finished', 'b3-unpaced unpaced', pick('b3-unpaced', 'unpaced'), e2e, '50 req/s on W1 during the job');
    add('50k submission, idle', 'b2-submit full-idle', pick('b2-submit', 'full-idle'), submits, 'Client send → 202; one submission per run');
    const loadTargets = spread(pick('b2-submit', 'full-load').map((r) => get(r, 'targets')).filter((v): v is number => v !== null));
    add('50k submission, under W1 load', 'b2-submit full-load', pick('b2-submit', 'full-load'), submits, `Client send → 202; one per run; ${loadTargets} targets (interactive moves before the snapshot)`);
    add('Same workspace (W1), paced job', 'b3 w1-load', pick('b3', 'w1-load'), tail('w1'), 'Requests completed during execution');
    add('Same workspace (W1), unpaced job', 'b3-unpaced unpaced', pick('b3-unpaced', 'unpaced'), tail('w1'), 'Execution lasts ~2-3 s: few requests per run');
    add('Same workspace (W1), unpaced, moves on target deals', 'b3-unpaced unpaced-targeted', pick('b3-unpaced', 'unpaced-targeted'), tail('w1'), 'Moves and cursors drawn from the job\'s target set');
    add('Same workspace (W1), paced, moves on target deals', 'b3-unpaced paced-targeted', pick('b3-unpaced', 'paced-targeted'), tail('w1'), 'Comparison for the targeted unpaced run');
    add('Other workspace (W2), paced job', 'b4 w2-load', pick('b4', 'w2-load'), tail('w2'), 'Requests completed during execution');
    add('Other workspace (W2), unpaced jobs', 'b6 workers-2-pacing-off', pick('b6', 'workers-2-pacing-off'), tail('w2'), 'Five concurrent jobs (B6), not B4; ~3 s window');
    const toDone = (rs: Run[]) => {
      const v = cell(rs, 'signal_to_completed_ms', 1000, 1);
      return v === '–' ? 'unavailable (not recorded by these runs)' : `${v} s`;
    };
    add('SIGKILL at 30,000 moved → job completed', 'b7 sigkill', pick('b7', 'sigkill'), toDone, 'Database clock; includes the 30 s lease expiry');
    add('SIGKILL inside a chunk → job completed', 'b7 sigkill-mid-chunk', pick('b7', 'sigkill-mid-chunk'), toDone, 'Database clock; includes the 30 s lease expiry');
    add('SIGTERM at 30,000 moved → job completed', 'b8 sigterm', pick('b8', 'sigterm'), toDone, 'Database clock; graceful yield, no lease wait');
    add('SIGTERM inside a chunk → job completed', 'b8 sigterm-mid-chunk', pick('b8', 'sigterm-mid-chunk'), toDone, 'Database clock; graceful yield, no lease wait');
    sections.push('### Summary', table(['Measurement', 'Scenario', 'Runs', 'Result: median [min–max]', 'Note'], rows));
  }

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

  const unpacedAlone = groups(runs, 'b2-unpaced');
  if (unpacedAlone.length > 0) {
    sections.push(
      '### B2 unpaced — 50,000-deal bulk move alone, pacing off (2 workers, chunk 500)',
      table(['Config', ...JOB, 'Wall s', 'Moved', 'Runs pass'], unpacedAlone.map(([v, rs]) => [v, ...jobCols(rs), cell(rs, 'job.wall_ms', 1000, 1), cell(rs, 'job.outcome.moved'), passes(rs)])),
    );
  }

  const sameWs = [
    ['paced', 'all of W1', pick('b3', 'w1-load'), 'b3'],
    ['off', 'all of W1', pick('b3-unpaced', 'unpaced'), 'b3-unpaced'],
    ['off', 'target set', pick('b3-unpaced', 'unpaced-targeted'), 'b3-unpaced'],
    ['paced', 'target set', pick('b3-unpaced', 'paced-targeted'), 'b3-unpaced'],
  ] as const;
  if (sameWs.some(([, , rs]) => rs.length > 0 && rs[0]!.scenario === 'b3-unpaced')) {
    sections.push(
      '### B3 unpaced — same-workspace interference with and without pacing (load on W1, 50 req/s)',
      table(
        ['Pacing', 'Deals drawn from', 'Scenario', ...LAT, 'Moves', 'Move p95 ms', 'Move p99 ms', '503 busy_retry', 'Targets', 'Skipped (modified)', 'Exec s', 'Rows/s', 'Wall s', 'Lock-timeout retries', 'Lock-wait samples', 'Runs pass'],
        sameWs
          .filter(([, , rs]) => rs.length > 0)
          .map(([pacing, drawn, rs, scenario]) => [
            pacing,
            drawn,
            scenario,
            ...latency(rs, 'load.window.w1'),
            total(rs, 'load.window.w1.moves'),
            cell(rs, 'load.window.w1.move_p95', 1, 1),
            cell(rs, 'load.window.w1.move_p99', 1, 1),
            String(sum(rs, 'load.window.w1.outcomes.503_busy_retry')),
            cell(rs, 'job.total'),
            cell(rs, 'job.outcome.skipped'),
            cell(rs, 'job.exec_ms', 1000, 1),
            cell(rs, 'job.rows_per_sec'),
            cell(rs, 'job.wall_ms', 1000, 1),
            cell(rs, 'job.chunks.retries.55P03'),
            cell(rs, 'db.activity.waits.Lock'),
            passes(rs),
          ]),
      ),
    );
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
    // Targets per run, summed over its jobs (a whole-workspace job excludes deals already in its
    // destination); every run should agree, and the heading shows each distinct total.
    const totals = [...new Set(b6.flatMap(([, rs]) => rs.map((r) => Object.values((r.jobs as Record<string, Json>) ?? {}).reduce((n, j) => n + (get(j, 'total') ?? 0), 0))))];
    const jobCount = [...new Set(b6.flatMap(([, rs]) => rs.map((r) => Object.keys((r.jobs as Json) ?? {}).length)))];
    sections.push(
      `### B6 — Worker sweep (50k in W1 + whole-workspace jobs in W3–W6: ${jobCount.join('/')} jobs, ${totals.map((t) => t.toLocaleString('en-US')).join(' / ')} deals; load on W2)`,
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
        ['Signal', 'Moved at signal', 'Moved after session ended', 'Signal → session ended ms', 'Signal → new lease ms', 'Signal → completed s', 'Attempts', 'Exec s', 'Wall s', 'Moved', 'Runs pass'],
        recovery.map(([v, rs]) => [
          v.toUpperCase(),
          cell(rs, 'moved_at_signal'),
          cell(rs, 'moved_after_session_ended'),
          cell(rs, 'signal_to_session_end_ms'),
          cell(rs, 'signal_to_reclaim_ms'),
          cell(rs, 'signal_to_completed_ms', 1000, 1),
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
