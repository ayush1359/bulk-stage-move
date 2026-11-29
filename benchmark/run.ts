import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { type Client } from 'pg';
import { BENCH_DB, benchAdminUrl, connect, recreateFromTemplate, urlFor } from './bench-db';
import { loadIds } from './dataset';
import { checkInvariants, type Violation } from './invariants';
import { type ChunkStats, chunkStats, type JobRow, jobRow, recoveryChecks, submit, type Submitted, waitForCompletion, waitUntil } from './jobs';
import { errorRate, type LoadResult, loadTarget, type LoadTarget, loadTargetIn, runLoad, windowStats } from './load';
import {
  type ActivitySample,
  hotRatios,
  lastTransitionId,
  sampleActivity,
  stageArithmetic,
  stageCounts,
  tableUpdates,
  walBytesSince,
  walLsn,
  workspaceHashes,
} from './measure';
import { API_URL, BASELINE, containerFor, PACING_OFF, run, type StackConfig, startApp, startDatabase, stopApp, workerLogs } from './stack';
import { resolveTargets, type ResolvedTarget, verifyTargetFilters } from './targets';

/**
 * The benchmark scenarios (BENCHMARKS.md), one function each. Usage, from the repository root:
 *
 *   node dist-bench/benchmark/run.js <scenario...|all> [--reps N]      (make bench-<scenario>)
 *
 * Every run starts from a fresh copy of the template, verifies the target counts (recording
 * EXPLAIN (ANALYZE, BUFFERS) of each target statement), warms up with read-only traffic, and
 * ends with the invariant checks. Each run's raw result is written to benchmark/results/raw/.
 */

const RATE = 50; // interactive req/s per workspace
const WINDOW_S = 20; // interactive window, inside a paced 50k job's ~25 s of execution
const OUT = process.env.BENCH_OUT ?? join('benchmark', 'results', 'raw');

/** Runs a step and reports how long it took (stderr), so slow harness steps are visible. */
async function phase<T>(name: string, step: () => Promise<T>): Promise<T> {
  const started = Date.now();
  try {
    return await step();
  } finally {
    console.error(`  [${new Date().toISOString()}] ${name}: ${Date.now() - started} ms`);
  }
}

interface Context {
  db: Client;
  admin: Client;
  config: StackConfig;
  targets: Awaited<ReturnType<typeof resolveTargets>>;
  load: Record<'w1' | 'w2', LoadTarget>;
  plans: Record<string, string>;
}

async function prepare(admin: Client, config: StackConfig): Promise<Context> {
  await phase('stop app', stopApp);
  await phase('recreate bsm_bench from template', () => recreateFromTemplate(admin));
  await phase(`start app (${JSON.stringify(config)})`, () => startApp(config));
  const db = await connect(urlFor(BENCH_DB));
  const verified = await phase('verify targets + EXPLAIN ANALYZE', () => verifyTargetFilters(db));
  if (verified.problems.length > 0) throw new Error(`dataset mismatch: ${verified.problems.join('; ')}`);
  const load = { w1: await loadTarget(db, 'w1', 'W1'), w2: await loadTarget(db, 'w2', 'W2') };
  // Read-only warm-up (MOVE_SHARE=0): caches and connections warm, data untouched.
  await phase('warm-up', () => runLoad([load.w1, load.w2], { ratePerSec: 20, durationSec: 5, moveShare: 0 }));
  return { db, admin, config, targets: await resolveTargets(db), load, plans: verified.plans };
}

interface DbEffects {
  wal_bytes: number;
  hot: ReturnType<typeof hotRatios>;
  activity: ActivitySample;
  /** Workspaces whose (id, stage_id, version) hash changed during the run. */
  changed_workspaces: string[];
  unexpected_changes: string[];
  stage_arithmetic_mismatches: Awaited<ReturnType<typeof stageArithmetic>>;
  invariant_violations: Violation[];
  jobs_not_terminal: number;
}

/** Runs `work` between before/after measurements and the correctness checks. */
async function observe<T>(ctx: Context, touches: string[], work: () => Promise<T>): Promise<{ value: T; effects: DbEffects; since: string }> {
  const { db } = ctx;
  const since = (await db.query<{ now: Date }>('SELECT now()')).rows[0]!.now.toISOString();
  const lsn = await walLsn(db);
  const updates = await tableUpdates(db);
  const hashes = await phase('hashes before', () => workspaceHashes(db));
  const counts = await stageCounts(db);
  const transitionsBefore = await lastTransitionId(db);
  const sampler = await sampleActivity();
  let value: T;
  try {
    value = await phase('scenario', work);
  } catch (err) {
    await sampler.stop();
    throw err;
  }
  const activity = await sampler.stop();
  await new Promise((r) => setTimeout(r, 1_500)); // let backends flush their table statistics
  // After the measured window: fresh planner statistics for the checks below. Without them the
  // planner still sees the template's empty job tables and the checks take a minute, not 100 ms.
  await phase('analyze', () => db.query('ANALYZE bulk_jobs, bulk_job_items, stage_transitions, opportunities'));
  const after = await phase('hashes after', () => workspaceHashes(db));
  const changed = Object.keys(after).filter((w) => after[w] !== hashes[w]);
  const notTerminal = await db.query<{ n: number }>("SELECT count(*)::int AS n FROM bulk_jobs WHERE status IN ('queued', 'running')");
  return {
    value,
    since,
    effects: {
      wal_bytes: await walBytesSince(db, lsn),
      hot: hotRatios(updates, await tableUpdates(db)),
      activity,
      changed_workspaces: changed,
      unexpected_changes: changed.filter((w) => !touches.includes(w)),
      stage_arithmetic_mismatches: await phase('stage arithmetic', () => stageArithmetic(db, counts, transitionsBefore)),
      invariant_violations: await phase('invariants', () => checkInvariants(db)),
      jobs_not_terminal: notTerminal.rows[0]!.n,
    },
  };
}

function passed(effects: DbEffects): boolean {
  return (
    effects.invariant_violations.length === 0 &&
    effects.unexpected_changes.length === 0 &&
    effects.stage_arithmetic_mismatches.length === 0 &&
    effects.jobs_not_terminal === 0
  );
}

const ms = (from: Date | string | null, to: Date | string | null): number | null =>
  from && to ? new Date(to).getTime() - new Date(from).getTime() : null;

interface JobReport {
  job_id: number;
  total: number;
  outcome: { moved: number; skipped: number; failed: number; pending: number };
  attempts: number;
  submit_ms: number;
  queue_wait_ms: number | null;
  first_progress_ms: number | null;
  exec_ms: number | null;
  wall_ms: number | null;
  final_chunk_to_completion_ms: number | null;
  rows_per_sec: number | null;
  chunks: ChunkStats;
}

function jobReport(s: Submitted, job: JobRow, stats: ChunkStats): JobReport {
  const processed = job.moved_count + job.skipped_count + job.failed_count;
  const exec = ms(job.started_at, job.finished_at);
  return {
    job_id: job.id,
    total: job.total_count,
    outcome: { moved: job.moved_count, skipped: job.skipped_count, failed: job.failed_count, pending: job.total_count - processed },
    attempts: job.attempts,
    submit_ms: Math.round(s.ms),
    queue_wait_ms: ms(job.created_at, job.started_at),
    first_progress_ms: ms(job.created_at, stats.firstCommitAt),
    exec_ms: exec,
    wall_ms: ms(job.created_at, job.finished_at),
    final_chunk_to_completion_ms: ms(stats.lastCommitAt, job.finished_at),
    rows_per_sec: exec ? Math.round((processed / exec) * 1000) : null,
    chunks: stats,
  };
}

let keySeq = 0;
const key = (label: string): string => `bench-${label}-${Date.now()}-${keySeq++}`;

/** One 50k job in W1, optionally with interactive load during its execution. */
async function bulkRun(ctx: Context, opts: { loadOn?: ('w1' | 'w2')[]; touches: string[] }) {
  const target = ctx.targets.full;
  const run = await observe(ctx, opts.touches, async () => {
    const submitted = await submit(API_URL, target.workspaceId, target.body, key('full'));
    let load: LoadResult | undefined;
    if (opts.loadOn) {
      await waitUntil(async () => ((await jobRow(ctx.db, submitted.jobId)).moved_count > 0 ? true : undefined), 60_000, 'first progress');
      load = await runLoad(opts.loadOn.map((l) => ctx.load[l]), { ratePerSec: RATE, durationSec: WINDOW_S });
    }
    const job = await waitForCompletion(ctx.db, submitted.jobId, 600_000);
    return { submitted, job, load };
  });
  const { job, load } = run.value;
  const stats = chunkStats(await workerLogs(run.since), job.id);
  return {
    job: jobReport(run.value.submitted, job, stats),
    // Only requests completed while the job was executing (claim to completion).
    load: load ? summarizeLoad(load, job.started_at!.getTime(), job.finished_at!.getTime()) : null,
    db: run.effects,
    passed: passed(run.effects),
  };
}

/**
 * One 50k job in W1 with interactive load that starts before the submission and outlasts the job,
 * so the latency window [started_at, finished_at] is covered even when an unpaced job finishes in
 * about 2 s (k6 needs 1-2 s to start). Used by the unpaced comparisons (b2-unpaced, b3-unpaced).
 */
async function bulkRunWithLeadingLoad(ctx: Context, opts: { load: LoadTarget | null; loadS: number; touches: string[] }) {
  const target = ctx.targets.full;
  const run = await observe(ctx, opts.touches, async () => {
    const loading = opts.load ? runLoad([opts.load], { ratePerSec: RATE, durationSec: opts.loadS }) : undefined;
    if (loading) await new Promise((r) => setTimeout(r, 3_000));
    const submitted = await submit(API_URL, target.workspaceId, target.body, key('full'));
    const job = await waitForCompletion(ctx.db, submitted.jobId, 600_000);
    return { submitted, job, load: loading ? await loading : undefined };
  });
  const { job, load } = run.value;
  const stats = chunkStats(await workerLogs(run.since), job.id);
  return {
    job: jobReport(run.value.submitted, job, stats),
    load: load ? summarizeLoad(load, job.started_at!.getTime(), job.finished_at!.getTime()) : null,
    db: run.effects,
    passed: passed(run.effects),
  };
}

/**
 * A load run, reduced to what is reported: per workspace, the requests completed inside
 * [from, to] (the bulk execution window), plus the whole run's k6 summary for reference.
 */
function summarizeLoad(load: LoadResult, from = -Infinity, to = Infinity) {
  const { summary, points } = load;
  const first = Math.min(...points.map((p) => p.at));
  const last = Math.max(...points.map((p) => p.at));
  return {
    rate_per_workspace: summary.rate_per_workspace,
    duration: summary.duration,
    dropped_iterations: summary.dropped_iterations,
    window: Object.fromEntries(
      Object.keys(summary.workspaces).map((label) => [label, windowStats(points, label, Math.max(from, first), Math.min(to, last))]),
    ),
    whole_run: Object.fromEntries(
      Object.entries(summary.workspaces).map(([label, w]) => [
        label,
        { requests: w.all.count + w.outcomes.timeout_or_network, p50: round(w.all.p50), p95: round(w.all.p95), p99: round(w.all.p99), error_rate: round(errorRate(w), 4) },
      ]),
    ),
  };
}

const round = (n: number, digits = 1): number => Math.round(n * 10 ** digits) / 10 ** digits;

// ---------------------------------------------------------------------------------------------
// Scenarios. Each returns one record per variant for one repetition.

type Result = Record<string, unknown> & { variant: string; passed: boolean };

const scenarios: Record<string, (admin: Client) => Promise<Result[]>> = {
  /** B1: interactive latency with no bulk job, on W1 and on W2 (each alone). */
  async b1(admin) {
    const ctx = await prepare(admin, BASELINE);
    const out: Result[] = [];
    for (const label of ['w1', 'w2'] as const) {
      const run = await observe(ctx, [label.toUpperCase()], () => runLoad([ctx.load[label]], { ratePerSec: RATE, durationSec: WINDOW_S }));
      out.push({ variant: label, config: ctx.config, load: summarizeLoad(run.value), db: run.effects, passed: passed(run.effects) });
    }
    await ctx.db.end();
    return out;
  },

  /** B2: the 50k job alone (baseline: 2 workers, chunk 500, 2,000 rows/s). */
  async b2(admin) {
    const ctx = await prepare(admin, BASELINE);
    const r = await bulkRun(ctx, { touches: ['W1'] });
    await ctx.db.end();
    return [{ variant: 'baseline', config: ctx.config, plans: ctx.plans, ...r }];
  },

  /** B2 (submission): POST /bulk-moves latency at ~1k, ~10k and 50k targets; idle, under load, 2 and 4 at once. */
  async 'b2-submit'(admin) {
    const out: Result[] = [];
    for (const size of ['small', 'medium', 'full'] as const) {
      for (const mode of ['idle', 'load', 'concurrent-2', 'concurrent-4'] as const) {
        // No workers: jobs only queue, so only submission is measured.
        const ctx = await prepare(admin, { ...BASELINE, workers: 0 });
        const t: ResolvedTarget = ctx.targets[size];
        const parallel = mode === 'concurrent-2' ? 2 : mode === 'concurrent-4' ? 4 : 1;
        const run = await observe(ctx, ['W1'], async () => {
          const submitOnce = () => Promise.all(Array.from({ length: parallel }, () => submit(API_URL, t.workspaceId, t.body, key(size))));
          if (mode !== 'load') return { submissions: await submitOnce(), load: undefined };
          const load = runLoad([ctx.load.w1], { ratePerSec: RATE, durationSec: WINDOW_S });
          await new Promise((r) => setTimeout(r, 3_000));
          const submissions = await submitOnce();
          return { submissions, load: await load };
        });
        out.push({
          variant: `${size}-${mode}`,
          targets: run.value.submissions[0]!.total,
          submit_ms: run.value.submissions.map((s) => Math.round(s.ms)),
          load: run.value.load ? summarizeLoad(run.value.load) : null,
          plan: ctx.plans[size],
          // Without workers the jobs stay queued by design, so only the invariants decide here.
          db: run.effects,
          passed: run.effects.invariant_violations.length === 0 && run.effects.stage_arithmetic_mismatches.length === 0,
        });
        await ctx.db.end();
      }
    }
    return out;
  },

  /**
   * B2 unpaced: the 50k job alone with pacing off (1,000,000 rows/s, which the job never reaches),
   * for the raw execution rate and the end-to-end time of an unpaced move. Not a recommended setting.
   */
  async 'b2-unpaced'(admin) {
    const ctx = await prepare(admin, { ...BASELINE, pacingRowsPerSec: PACING_OFF });
    const r = await bulkRunWithLeadingLoad(ctx, { load: null, loadS: 0, touches: ['W1'] });
    await ctx.db.end();
    return [{ variant: 'alone', config: ctx.config, ...r }];
  },

  /**
   * B3 unpaced: same-workspace interference without pacing. Interactive load on W1 (the B3 mix and
   * rate) while W1's 50k job runs with pacing off. Variants:
   * - unpaced: the B3 workload (deals drawn from all of W1), comparable to B3.
   * - unpaced-targeted: manual moves and list cursors drawn from the job's own target set, so
   *   moves contend with the chunks for the same rows.
   * - paced-targeted: the same targeted workload at the default pacing, the comparison for it.
   * Load starts 3 s before the submission in every variant (see bulkRunWithLeadingLoad).
   */
  async 'b3-unpaced'(admin) {
    const out: Result[] = [];
    for (const variant of ['unpaced', 'unpaced-targeted', 'paced-targeted'] as const) {
      const pacing = variant === 'paced-targeted' ? BASELINE.pacingRowsPerSec : PACING_OFF;
      const ctx = await prepare(admin, { ...BASELINE, pacingRowsPerSec: pacing });
      const load = variant === 'unpaced' ? ctx.load.w1 : await loadTargetIn(ctx.db, 'w1', 'W1', ctx.targets.full.body.filters);
      const r = await bulkRunWithLeadingLoad(ctx, { load, loadS: pacing === PACING_OFF ? 12 : 40, touches: ['W1'] });
      out.push({ variant, config: ctx.config, targeted_sample: variant !== 'unpaced', ...r });
      await ctx.db.end();
    }
    return out;
  },

  /** B3: same-workspace interference: interactive load on W1 while W1's 50k job runs. */
  async b3(admin) {
    const ctx = await prepare(admin, BASELINE);
    const r = await bulkRun(ctx, { loadOn: ['w1'], touches: ['W1'] });
    await ctx.db.end();
    return [{ variant: 'w1-load', config: ctx.config, ...r }];
  },

  /** B4: cross-workspace isolation: interactive load on W2 while W1's 50k job runs. */
  async b4(admin) {
    const ctx = await prepare(admin, BASELINE);
    const r = await bulkRun(ctx, { loadOn: ['w2'], touches: ['W1', 'W2'] });
    await ctx.db.end();
    return [{ variant: 'w2-load', config: ctx.config, ...r }];
  },

  /** B5: chunk-size sweep, with interactive load on W1 and W2 at once. */
  async b5(admin) {
    const out: Result[] = [];
    for (const chunkSize of [100, 250, 500, 1_000, 2_000]) {
      const ctx = await prepare(admin, { ...BASELINE, chunkSize });
      const r = await bulkRun(ctx, { loadOn: ['w1', 'w2'], touches: ['W1', 'W2'] });
      out.push({ variant: `chunk-${chunkSize}`, config: ctx.config, ...r });
      await ctx.db.end();
    }
    return out;
  },

  /**
   * B6: worker sweep (1, 2, 4 replicas) × pacing on/off. One worker runs one job, and one job per
   * workspace runs at a time, so the workload is the 50k W1 job plus a whole-workspace job in each
   * of W3–W6, submitted together, with interactive load on W2. A whole-workspace job excludes the
   * deals already in its destination stage, so the total is read from the jobs (report.ts).
   */
  async b6(admin) {
    const out: Result[] = [];
    for (const workers of [1, 2, 4]) {
      for (const pacing of [BASELINE.pacingRowsPerSec, PACING_OFF]) {
        const ctx = await prepare(admin, { ...BASELINE, workers, pacingRowsPerSec: pacing });
        const ids = await loadIds(ctx.db);
        const jobs: { name: string; workspace: number; body: ResolvedTarget['body'] }[] = [
          { name: 'W1', workspace: ctx.targets.full.workspaceId, body: ctx.targets.full.body },
          ...['W3', 'W4', 'W5', 'W6'].map((w) => ({
            name: w,
            workspace: ids.workspaces[w]!,
            body: { destination_stage_id: ids.stages[w]!.at(-1)!, filters: {} },
          })),
        ];
        // Load starts first (k6 needs ~1-2 s to boot) and outlasts the jobs: unpaced, they finish in
        // about 3 s. Latency is then taken only from requests inside the execution window.
        const loadS = pacing === PACING_OFF ? 10 : 45;
        const run = await observe(ctx, ['W1', 'W2', 'W3', 'W4', 'W5', 'W6'], async () => {
          const loading = runLoad([ctx.load.w2], { ratePerSec: RATE, durationSec: loadS });
          await new Promise((r) => setTimeout(r, 3_000));
          const submitted = [];
          for (const j of jobs) submitted.push(await submit(API_URL, j.workspace, j.body, key(j.name)));
          const done = [];
          for (const s of submitted) done.push(await waitForCompletion(ctx.db, s.jobId, 600_000));
          return { submitted, done, load: await loading };
        });
        const logs = await workerLogs(run.since);
        const reports = run.value.done.map((job, i) => jobReport(run.value.submitted[i]!, job, chunkStats(logs, job.id)));
        const first = Math.min(...run.value.done.map((j) => j.created_at.getTime()));
        const firstStart = Math.min(...run.value.done.map((j) => j.started_at!.getTime()));
        const last = Math.max(...run.value.done.map((j) => j.finished_at!.getTime()));
        const processed = reports.reduce((n, r) => n + r.outcome.moved + r.outcome.skipped + r.outcome.failed, 0);
        out.push({
          variant: `workers-${workers}-pacing-${pacing === PACING_OFF ? 'off' : 'on'}`,
          config: ctx.config,
          makespan_ms: last - first,
          aggregate_rows_per_sec: Math.round((processed / (last - first)) * 1000),
          jobs: Object.fromEntries(jobs.map((j, i) => [j.name, reports[i]])),
          load: summarizeLoad(run.value.load, firstStart, last),
          db: run.effects,
          passed: passed(run.effects),
        });
        await ctx.db.end();
      }
    }
    return out;
  },

  /**
   * B7: SIGKILL the owning worker once moved_count ≥ 30,000; recovery by lease expiry. Twice: at
   * whatever point the signal lands (with pacing, usually between chunks), and pinned inside a
   * chunk transaction, so the rollback of an in-flight chunk is exercised every time.
   */
  async b7(admin) {
    return [await recoveryRun(admin, 'SIGKILL', false), await recoveryRun(admin, 'SIGKILL', true)];
  },

  /** B8: the same with SIGTERM: the documented yield, and the chunk in flight completing first. */
  async b8(admin) {
    return [await recoveryRun(admin, 'SIGTERM', false), await recoveryRun(admin, 'SIGTERM', true)];
  },
};

/** The first item of chunk 62 at chunk size 500: a pinned worker has committed exactly 30,500. */
const PIN_SEQ = 30_501;

async function recoveryRun(admin: Client, signal: 'SIGKILL' | 'SIGTERM', pinned: boolean): Promise<Result> {
  const ctx = await prepare(admin, BASELINE);
  const target = ctx.targets.full;
  const lease = async (jobId: number) =>
    (await ctx.db.query<{ token: string | null; status: string }>('SELECT lease_token AS token, status FROM bulk_jobs WHERE id = $1', [jobId])).rows[0]!;
  // Pinned: a session holds the row of item PIN_SEQ, so the worker blocks inside that chunk's
  // transaction (its CAS waits, up to lock_timeout = 2 s) while the signal is delivered.
  const holder = pinned ? await connect(urlFor(BENCH_DB)) : null;
  const observed = await observe(ctx, ['W1'], async () => {
    const submitted = await submit(API_URL, target.workspaceId, target.body, key(signal));
    let holderPid = 0;
    if (holder) {
      holderPid = (await holder.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!.pid;
      await holder.query('BEGIN');
      await holder.query(
        'SELECT 1 FROM opportunities WHERE id = (SELECT opportunity_id FROM bulk_job_items WHERE job_id = $1 AND seq = $2) FOR UPDATE',
        [submitted.jobId, PIN_SEQ],
      );
    }
    const before = await waitUntil(
      async () => {
        const j = await jobRow(ctx.db, submitted.jobId);
        if (j.moved_count < 30_000) return undefined;
        if (!holder) return j;
        const { rowCount } = await ctx.db.query(
          `SELECT 1 FROM pg_stat_activity WHERE application_name = 'bsm-worker:' || $1
              AND wait_event_type = 'Lock' AND $2 = ANY (pg_blocking_pids(pid))`,
          [j.lease_owner, holderPid],
        );
        return rowCount === 1 ? j : undefined;
      },
      300_000,
      pinned ? 'the worker blocked inside chunk 62' : 'moved_count >= 30000',
      10,
    );
    const owner = before.lease_owner!;
    const { token } = await lease(submitted.jobId);
    // The owner's session just before the signal: inside a chunk transaction, or between chunks
    // (pacing leaves a worker idle most of the time). The signal itself takes ~0.1-0.2 s to land.
    const backend = await ctx.db.query<{ pid: number; state: string; in_transaction: boolean }>(
      "SELECT pid, state, xact_start IS NOT NULL AS in_transaction FROM pg_stat_activity WHERE application_name = 'bsm-worker:' || $1",
      [owner],
    );
    const container = await containerFor(owner);
    // The database clock just before the signal, so signal -> completed pairs with finished_at.
    const signalDbAt = (await ctx.db.query<{ t: Date }>('SELECT clock_timestamp() AS t')).rows[0]!.t;
    const signalledAt = new Date();
    if (signal === 'SIGKILL') {
      await run('docker', ['kill', '--signal', 'KILL', container]);
    } else if (!holder) {
      await run('docker', ['stop', '--time', '15', container]); // SIGTERM, as a deploy stops it; waits for the exit
    } else {
      // `docker stop` would wait for the exit, and the pinned chunk cannot finish while the row is
      // held: deliver SIGTERM, release the row half a second later, then wait for the exit.
      await run('docker', ['kill', '--signal', 'TERM', container]);
      await new Promise((r) => setTimeout(r, 500));
      await holder.query('ROLLBACK');
      await run('docker', ['wait', container]);
    }
    const signalDone = new Date();
    // The owner's database session ends; PostgreSQL rolls back whatever it had open.
    await waitUntil(
      async () => {
        const { rowCount } = await ctx.db.query('SELECT 1 FROM pg_stat_activity WHERE pid = ANY($1)', [backend.rows.map((r) => r.pid)]);
        return rowCount === 0 ? true : undefined;
      },
      60_000,
      'the signalled worker’s session to end',
    );
    const sessionEndedAt = new Date();
    const afterSignal = await jobRow(ctx.db, submitted.jobId);
    if (holder && signal === 'SIGKILL') await holder.query('ROLLBACK'); // only once the killed session is gone
    // Taken over: a new lease token (whichever replica, the restarted one included), or done.
    await waitUntil(
      async () => {
        const l = await lease(submitted.jobId);
        return (l.status === 'running' && l.token !== token) || l.status === 'completed' ? true : undefined;
      },
      120_000,
      'another lease on the job',
    );
    const reclaimedAt = new Date();
    const reclaimed = await jobRow(ctx.db, submitted.jobId);
    const job = await waitForCompletion(ctx.db, submitted.jobId, 600_000);
    const restart = (await run('docker', ['inspect', '-f', '{{.State.Running}} {{.RestartCount}}', container])).trim();
    return { submitted, before, owner, backend: backend.rows[0], signalDbAt, signalledAt, signalDone, sessionEndedAt, afterSignal, reclaimed, reclaimedAt, job, restart };
  });
  await holder?.end();
  const v = observed.value;
  const logs = await workerLogs(observed.since);
  const stats = chunkStats(logs, v.job.id);
  // Restore the signalled replica for the next run (the restart policy may already have).
  await startApp(ctx.config);
  await ctx.db.end();
  const checks = recoveryChecks(signal, {
    atSignal: v.before,
    afterSessionEnded: v.afterSignal,
    reclaimed: v.reclaimed,
    final: v.job,
    stopYields: stats.yields.stop ?? 0,
  });
  if (pinned) {
    // The chunk in flight at the signal: SIGKILL rolls it back (nothing beyond 30,500), SIGTERM
    // lets it commit (exactly one more chunk, 31,000) before the job yields. Judged by the cursor
    // the next owner was handed at its claim, which is the state at the handover. A read after
    // the session ended can race with that next owner's first chunk after a SIGTERM yield, since
    // there is no lease wait.
    const handover = logs
      .filter((l) => l.jobId === v.job.id && l.msg === 'job claimed')
      .sort((a, b) => a.time.localeCompare(b.time))[1];
    checks.in_flight_chunk_as_documented =
      v.before.moved_count === PIN_SEQ - 1 && handover?.cursorSeq === (signal === 'SIGKILL' ? PIN_SEQ - 1 : PIN_SEQ - 1 + 500);
  }
  return {
    variant: `${signal.toLowerCase()}${pinned ? '-mid-chunk' : ''}`,
    pinned_inside_chunk: pinned,
    config: ctx.config,
    signal,
    moved_at_signal: v.before.moved_count,
    moved_after_session_ended: v.afterSignal.moved_count,
    status_after_session_ended: v.afterSignal.status,
    signal_to_session_end_ms: ms(v.signalledAt, v.sessionEndedAt),
    signal_to_reclaim_ms: ms(v.signalledAt, v.reclaimedAt),
    // Both on the database clock: from just before the signal to the job's finished_at.
    signal_to_completed_ms: ms(v.signalDbAt, v.job.finished_at),
    reclaimed_by: v.reclaimed.lease_owner,
    reclaimed_by_restarted_owner: v.reclaimed.lease_owner === v.owner,
    owner_backend_before_signal: v.backend ?? null,
    signalled_container_after: v.restart, // "<running> <restart count>"
    claims: logs
      .filter((l) => l.jobId === v.job.id && l.msg === 'job claimed')
      .sort((a, b) => a.time.localeCompare(b.time))
      .map((l) => ({ at: l.time, attempt: l.attempt, cursorSeq: l.cursorSeq })),
    job: jobReport(v.submitted, v.job, stats),
    checks,
    db: observed.effects,
    passed: passed(observed.effects) && Object.values(checks).every((c) => c !== false),
  };
}

/** The environment every run reports, recorded once per invocation. */
async function environment(admin: Client): Promise<Record<string, unknown>> {
  const sh = async (cmd: string, args: string[]): Promise<string> => (await run(cmd, args).catch((e: unknown) => String(e))).trim();
  const settings = await admin.query<{ name: string; setting: string; unit: string | null; source: string }>(
    `SELECT name, setting, unit, source FROM pg_settings
      WHERE source NOT IN ('default', 'override') OR name IN
        ('shared_buffers', 'max_wal_size', 'synchronous_commit', 'autovacuum', 'work_mem', 'max_connections', 'wal_level', 'checkpoint_timeout')
      ORDER BY name`,
  );
  return {
    recorded_at: new Date().toISOString(),
    cpu: await sh('sysctl', ['-n', 'machdep.cpu.brand_string']),
    cores: await sh('sysctl', ['-n', 'hw.ncpu']),
    ram_bytes: await sh('sysctl', ['-n', 'hw.memsize']),
    os: await sh('sw_vers', ['-productVersion']),
    docker: await sh('docker', ['info', '--format', '{{.OperatingSystem}} {{.ServerVersion}}; VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes']),
    postgres: (await admin.query<{ v: string }>('SELECT version() AS v')).rows[0]!.v,
    postgres_settings: settings.rows,
    app_node: await sh('docker', ['run', '--rm', 'bulk-stage-move:local', 'node', '--version']),
    tool_node: process.version,
    git_commit: await sh('git', ['rev-parse', 'HEAD']),
    load_generator: 'k6 (constant-arrival-rate) in a container on the same machine',
    interactive_mix: `70% GET /stages/:id/opportunities?limit=50&after_id=…, 30% POST /opportunities/:id/move; ${RATE} req/s per workspace; ${WINDOW_S} s windows`,
  };
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const repsAt = args.indexOf('--reps');
  const reps = repsAt >= 0 ? Number(args[repsAt + 1]) : 3;
  const names = args.filter((a, i) => !a.startsWith('--') && (repsAt < 0 || i !== repsAt + 1));
  const order = ['b1', 'b2', 'b2-submit', 'b2-unpaced', 'b3', 'b3-unpaced', 'b4', 'b5', 'b6', 'b7', 'b8'];
  const selected = names.includes('all') ? order : names;
  const unknown = selected.filter((n) => !scenarios[n]);
  if (selected.length === 0 || unknown.length > 0) throw new Error(`usage: run.js <${order.join('|')}|all>... [--reps N] (unknown: ${unknown.join(', ')})`);

  await startDatabase();
  const admin = await connect(benchAdminUrl());
  await mkdir(OUT, { recursive: true });
  let failures = 0;
  try {
    await writeFile(join(OUT, `environment-${Date.now()}.json`), `${JSON.stringify(await environment(admin), null, 2)}\n`);
    for (const name of selected) {
      for (let rep = 1; rep <= reps; rep++) {
        const results = await scenarios[name]!(admin);
        for (const r of results) {
          await writeFile(join(OUT, `${name}--${r.variant}--r${rep}.json`), `${JSON.stringify({ scenario: name, rep, ...r }, null, 2)}\n`);
          if (!r.passed) failures += 1;
          console.log(`${name} ${r.variant} rep ${rep}: ${r.passed ? 'PASS' : 'FAIL'}`);
        }
      }
    }
  } finally {
    await admin.end();
  }
  if (failures > 0) {
    console.error(`${failures} run(s) failed their correctness checks`);
    process.exitCode = 1;
  }
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
