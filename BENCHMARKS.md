# Benchmarks

> **Read this first: one laptop, not production capacity.**
>
> - **Shared hardware:** every run was on a single Apple M3 Pro laptop. PostgreSQL, the API, the
>   workers and the k6 load generator shared its CPUs, memory and SSD inside one Docker VM.
> - **Not stopped:** idle containers from two unrelated projects were running.
> - **Light load:** the interactive load was 50 req/s per workspace, which is light for this
>   machine. No run found the point where bulk work starts to hurt interactive traffic.
>
> The numbers below are what happened on that machine. They support comparisons between
> configurations and show correctness under failure. They are **not** throughput or latency
> guarantees for any production deployment.

Every number comes from a scripted run of `benchmark/run.ts` against a fresh copy of the same
seeded dataset. Most configurations ran **3 times** (the unpaced same-workspace runs 5 times,
because their windows are short), and tables show **median [min–max]** over the runs; a single
value means all runs agreed. All 114 recorded runs passed every correctness check (one further
run failed a harness check and is kept, with its explanation, under
[Harness issues](#harness-issues)). Raw per-run output is in
[`benchmark/results/raw/`](benchmark/results/raw/), and `make bench-report` regenerates every
table in this document from it.

## Summary

Each value comes from paired timestamps of the same run (for example `finished_at − created_at`
of one job, on the database clock), never from adding medians of separate components. Latency is
over the requests completed while the job was executing.

| Measurement | Scenario | Runs | Result: median [min–max] | Note |
|---|---|---|---|---|
| 50k move, paced (2,000 rows/s): created → finished | b2 baseline | 3 | 26.0 [25.9–26.1] s (1983 [1982–1983] rows/s during execution) | Pacing-bound: the rate is the pacing cap |
| 50k move, unpaced: created → finished | b2-unpaced alone | 3 | 3.0 [2.8–3.2] s (22502 [20747–22727] rows/s during execution) | No interactive load; one job on one worker |
| 50k move, unpaced, same-workspace load: created → finished | b3-unpaced unpaced | 5 | 2.9 [2.8–3.4] s (22290 [21813–23310] rows/s during execution) | 50 req/s on W1 during the job |
| 50k submission, idle | b2-submit full-idle | 3 | 176 [172–204] ms | Client send → 202; one submission per run |
| 50k submission, under W1 load | b2-submit full-load | 3 | 229 [204–233] ms | Client send → 202; one per run; 49999 [49997–49999] targets (interactive moves before the snapshot) |
| Same workspace (W1), paced job | b3 w1-load | 3 | p95 6.0 [5.8–6.3] · p99 8.7 [7.4–8.8] ms; 3003 requests, 0 × 503 | Requests completed during execution |
| Same workspace (W1), unpaced job | b3-unpaced unpaced | 5 | p95 4.2 [4.2–4.6] · p99 6.8 [5.2–14.9] ms; 559 requests, 0 × 503 | Execution lasts ~2-3 s: few requests per run |
| Same workspace (W1), unpaced, moves on target deals | b3-unpaced unpaced-targeted | 5 | p95 3.6 [3.5–4.4] · p99 5.0 [4.7–6.6] ms; 569 requests, 0 × 503 | Moves and cursors drawn from the job's target set |
| Same workspace (W1), paced, moves on target deals | b3-unpaced paced-targeted | 5 | p95 5.8 [5.6–6.8] · p99 8.2 [7.1–69.6] ms; 6287 requests, 0 × 503 | Comparison for the targeted unpaced run |
| Other workspace (W2), paced job | b4 w2-load | 3 | p95 5.8 [5.6–6.3] · p99 7.3 [7.3–12.3] ms; 3003 requests, 0 × 503 | Requests completed during execution |
| Other workspace (W2), unpaced jobs | b6 workers-2-pacing-off | 3 | p95 3.9 [3.6–5.3] · p99 5.9 [4.1–6.8] ms; 336 requests, 0 × 503 | Five concurrent jobs (B6), not B4; ~3 s window |
| SIGKILL at 30,000 moved → job completed | b7 sigkill | 3 | 40.0 [39.9–40.0] s | Database clock; includes the 30 s lease expiry |
| SIGKILL inside a chunk → job completed | b7 sigkill-mid-chunk | 3 | 39.4 [39.4–39.6] s | Database clock; includes the 30 s lease expiry |
| SIGTERM at 30,000 moved → job completed | b8 sigterm | 3 | 10.8 [10.8–10.9] s | Database clock; graceful yield, no lease wait |
| SIGTERM inside a chunk → job completed | b8 sigterm-mid-chunk | 3 | 11.1 [11.0–11.1] s | Database clock; graceful yield, no lease wait |

- **Paced versus unpaced throughput.** The paced 1,983 rows/s is the 2,000 rows/s pacing cap,
  less per-chunk overhead: it measures the configuration, not the system. The unpaced rate
  (about 20,700–22,700 rows/s for one job) is what one worker achieved on this laptop, alone, for
  about 2.2 s of execution.
- **Sample sizes.** An unpaced job executes for about 2.2 s, so its latency windows hold about
  110 requests per run (559–569 over 5 runs); their p99 rests on a handful of samples. The paced
  windows hold about 1,000–1,260 requests per run.
- **Kill → completed** includes the remaining 19,500 deals at the paced rate (about 10 s). After
  SIGKILL it also includes the 30 s lease expiry; after SIGTERM, about 1 s until another worker
  claims the job.

**How to read the rest.** The text keeps four kinds of statement apart:

- **Observed:** a value in a results table, measured on the laptop.
- **Comparison:** a difference between two configurations measured on the same machine in the
  same session, such as chunk 100 versus chunk 2,000. These carry over better than absolute
  values do, though not necessarily to other hardware or heavier load.
- **Interpretation:** an explanation of an observation that was not tested separately. These are
  marked *hypothesis* where the data does not settle them.
- **Not measured:** anything about production, listed in [Not measured](#not-measured).

## Environment

| | |
|---|---|
| Machine | Apple M3 Pro, 11 cores, 18 GiB RAM, internal SSD (Apple Fabric), macOS 26.6.2 |
| Docker | OrbStack 29.8.2. One Linux VM with 11 CPUs and 8.8 GiB; no per-container limits |
| PostgreSQL | 17.12 (`postgres:17-alpine`), image defaults: `shared_buffers` 128 MB, `max_wal_size` 1 GB, `synchronous_commit` on, `work_mem` 4 MB, autovacuum on, `max_connections` 100 |
| Application | The production image (`bulk-stage-move:local`, Node v24.22.3), through docker compose. Two sessions: B1–B6 at commit `8bdc9f8`; B2 unpaced, B3 unpaced, B7 and B8 at `ec1a2a2`/`44db058`. Between them the application changed only by comments and the removal of a post-commit `pg_notify` that nothing listened to |
| Topology | API ×1 (interactive pool 5, submission pool 2), worker ×2 (1 connection each) unless a run varies it |
| Load generator | k6 2.4.0 (`grafana/k6@sha256:3d8e5c7f…`), `constant-arrival-rate` (an open model), in a container on the same network and machine |
| Harness | Node v24.18.0 on the host (`benchmark/`, built to `dist-bench/`) |
| Also running | Idle containers of two unrelated projects (under 2% CPU each, about 2 GB RAM in total), in both sessions. They were not stopped. In the second session the development stack of this repository was stopped; whether it was running in the first was not recorded |

The benchmark stack is a separate compose project (`bsm-bench`) with its own PostgreSQL volume, on
ports 5434 and 3001, so the development database is never touched. Recorded per invocation in
`benchmark/results/raw/environment-*.json`.

## Dataset

Generated inside PostgreSQL from seed `20261129` (`benchmark/dataset.ts`). The same seed
reproduces every row byte for byte, ids included (fingerprint in
[`benchmark/results/dataset.json`](benchmark/results/dataset.json)). Generation:
26.7 s for the rows (one `INSERT … SELECT`), plus 0.2 s for `VACUUM (ANALYZE, FREEZE)`. The result is 517,500 opportunities and 123 MB on disk. Rebuilding with `make bench-reset-dataset` gave the same fingerprint (`3723d637…`).

| Workspace | Opportunities | Stages (count per stage, stage 1 first) | Owners | Status open / won / lost / abandoned |
|---|---|---|---|---|
| W1 | 500,000 | 150,343 · 89,086 · 60,193 · 44,840 · 35,082 · 30,171 · 25,013 · 19,946 · 17,554 · 12,644 · 10,148 · 4,980 | 50 | 299,903 / 89,816 / 85,498 / 24,783 |
| W2 | 3,500 | 1,275 · 890 · 672 · 378 · 285 | 12 | 2,090 / 624 / 616 / 170 |
| W3 | 2,000 | 544 · 452 · 309 · 252 · 204 · 129 · 110 | 8 | 1,220 / 337 / 356 / 87 |
| W4 | 5,000 | 1,465 · 989 · 910 · 694 · 531 · 411 | 15 | 2,983 / 935 / 854 / 228 |
| W5 | 2,750 | 658 · 518 · 399 · 325 · 281 · 215 · 166 · 115 · 73 | 10 | 1,649 / 511 / 445 / 145 |
| W6 | 4,250 | 1,135 · 831 · 607 · 490 · 412 · 374 · 235 · 166 | 14 | 2,551 / 750 / 745 / 204 |

- **W1's stages** are skewed: 30% in stage 1, tapering to 1% in stage 12.
- **Owners** are skewed toward low-numbered owners. Owner ids never repeat across workspaces.
- **Values** are log-uniform between $10 and $100,000 (median about $1,000).
- **`created_at`** spans 2025-05-01 to 2026-11-01. Density rises linearly toward the present.
- **Insertion order:** all workspaces in one statement ordered by `created_at`, so ids follow
  creation time and W1's ids are interleaved with the other tenants' (34,750 workspace changes
  between consecutive ids). Workspaces and stages were also created in a shuffled order. W1 is
  workspace id 2, not 1.
- **Verification:** each run checks the dimensions against the spec and checks for any
  cross-workspace reference.

**Target sets.** The three fixed filters on W1 resolve stages by position (`benchmark/targets.ts`).
Before every run, each is re-counted with the submission's own SQL, and its plan is recorded:

| Target | Filter | Deals |
|---|---|---|
| small | stage 10, `open`, created ≥ 2026-09-25 | 997 |
| medium | stage 3, `open`, created ≥ 2026-08-15 | 9,498 |
| full | stage 1, created in [2026-01-01, 2026-06-05T21:58:18Z) | exactly 50,000 (the cap) |

All three move to W1's stage 12. The full window ends at the `created_at` of the 50,001st match,
which is exact because W1's timestamps are distinct. The materialization plan for the full target
is a bitmap scan of `opp_ws_stage_id` plus a sort of the 50,000 rows. In the three B2 runs, the
statement took 166, 263 and 165 ms. The items-to-job FK trigger accounted for 76, 162 and 80 ms
of that, about half each time.

## Method

- **Same starting state:** every run recreates `bsm_bench` from the seeded template (a file copy,
  under 0.5 s), restarts the API and workers with the run's configuration, and takes a checkpoint.
- **Warm-up:** 5 s of read-only interactive traffic (no moves, so the data is still identical).
- **Interactive workload:** 70% `GET /stages/:id/opportunities?limit=50&after_id=…`
  and 30% `POST /opportunities/:id/move`. Stages and deals are drawn at random: the deals from a
  fixed 5,000-deal sample of the workspace (W2 has only 3,500, all of them), the stages from all of
  its stages. The rate is 50 req/s per loaded workspace.
- **Open model:** k6 starts requests on schedule whatever the latency, and reports any start it
  could not make (`dropped_iterations` was 0 in every run). The timeout is 5 s.
- **Latency window:** latency counts only requests completed while the bulk work was executing,
  from the job's `started_at` to its `finished_at` (database clock). This uses k6's per-request
  samples, not its whole-run summary. B1 has no job, so its window is the whole 20 s run.
- **Bulk timings** come from committed timestamps (`created_at`, `started_at`, `finished_at`) and
  the workers' per-chunk log lines. Submission latency is measured client-side, from send to the
  202, separately from execution.
- **Database-side measurements:**
  - WAL bytes (`pg_current_wal_lsn` difference).
  - HOT ratios (`pg_stat_user_tables` deltas).
  - Peak connections and wait events, sampled from `pg_stat_activity` every 100 ms.
- **Correctness after every run:**
  - The invariant checker (`make bench-verify`): 8 checks, each a query for rows that must not
    exist.
  - A hash of `(id, stage_id, version)` per workspace, proving workspaces outside the scenario are
    untouched.
  - Stage-count arithmetic: for every stage, the count after minus the count before equals the
    transitions into it minus those out of it.
  - No job left queued or running. The exception is the submission-latency runs, which stop the
    workers so that jobs stay queued by design; there, only the invariants and the stage
    arithmetic decide.

  Any failure marks the run failed, and `make` exits non-zero.

## Scenarios

| Scenario | Question | Configuration |
|---|---|---|
| B1 interactive baseline | Interactive latency with no bulk work | Load on W1, then on W2; no job |
| B2 50k bulk move | Execution time, throughput, chunk cost, WAL, HOT | W1 `full` target alone, paced |
| B2 unpaced | The same move without pacing | W1 `full` target alone, pacing off |
| B2 submission latency | How long `POST /bulk-moves` takes, separately from execution | small / medium / full; idle, under load, 2 and 4 concurrent; workers stopped |
| B3 same-workspace | Does a paced job hurt its own workspace's interactive traffic? | Load on W1 while W1's 50k job runs |
| B3 unpaced | The same without pacing, and with moves aimed at the job's own deals | Load on W1; pacing off (B3 workload, and target-set workload); target-set workload paced, for comparison |
| B4 cross-workspace | Does a job hurt another workspace? | Load on W2 while W1's 50k job runs |
| B5 chunk-size sweep | Effect of chunk size on chunk duration, throughput and latency | Chunk 100, 250, 500, 1000, 2000; load on W1 and W2 |
| B6 worker sweep | Effect of the worker count and of pacing | 1, 2, 4 workers × pacing on/off; 5 jobs, 63,240 deals (from the runs); load on W2 |
| B7 SIGKILL | Crash recovery through lease expiry | Kill a worker at 30,000 moved |
| B8 SIGTERM | Graceful shutdown and yield | Signal a worker at 30,000 moved |
| After every run | Correctness | Invariant checks, workspace hashes, stage-count arithmetic |

"Pacing off" is run as 1,000,000 rows/s, because the configuration does not accept 0; no job
comes close to that rate. Pacing off is a measurement setting, not a recommended configuration.

## Reproduce

Requirements: Docker, plus Node 24 and `npm ci` on the host. The harness drives docker for scaling,
SIGKILL and SIGTERM, and runs k6 in a container.

```sh
make bench-seed            # benchmark PostgreSQL + dataset, verified (kept if already built)
make bench-b1              # interactive baseline, W1 then W2           (REPS=3 by default)
make bench-b2              # the 50k move alone
make bench-b2-unpaced      # the 50k move alone, pacing off
make bench-b2-submit       # submission latency: 3 sizes × idle / load / 2 / 4 concurrent
make bench-b3              # load on W1 while W1's 50k job runs
make bench-b3-unpaced REPS=5   # the same without pacing, B3 and target-set workloads, + paced target-set
make bench-b4              # load on W2 while W1's 50k job runs
make bench-b5              # chunk sizes 100, 250, 500, 1000, 2000 (load on W1 and W2)
make bench-b6              # 1, 2, 4 workers × pacing on/off
make bench-b7              # SIGKILL at 30,000 moved (as it lands, and pinned mid-chunk)
make bench-b8              # SIGTERM at 30,000 moved (as it lands, and pinned mid-chunk)
make bench-all             # all of the above (roughly 70 minutes with REPS=3, estimated)
make bench-report          # regenerate the tables below from benchmark/results/raw
make bench-verify          # invariant checks on bsm_bench; exits 1 on a violation
make bench-reset           # recreate bsm_bench from the template
make bench-reset-dataset   # rebuild the template from the seed
make bench-down            # stop the benchmark stack (make bench-destroy also deletes its volume)
```

Destructive steps (`bench-reset`, `bench-reset-dataset`, and the per-run recreate) refuse any
database whose name is not `bsm_bench` or `bsm_bench_*`.

**Result files**, all in `benchmark/results/`:

| File | Contents |
|---|---|
| `raw/<scenario>--<variant>--r<rep>.json` | One file per run (114): configuration, plans, job timings and chunk statistics, k6 latencies inside the window, database measurements, every check, `passed` |
| `raw/environment-<ms>.json` | Hardware, OS, Docker, PostgreSQL version and settings, Node versions, load generator and git commit, one per invocation (9). `git_commit` is the HEAD at run time. In the first session (`8bdc9f8`) the harness was uncommitted work, committed afterwards as `166a52e`; in the second, the harness was committed before the runs |
| `excluded/` | A run kept out of the tables, with the reason in [Harness issues](#harness-issues) |
| `dataset.json` | Dataset fingerprint, per-workspace distribution, generation timings, target counts |
| `summary.md` | The result tables, generated by `make bench-report` |

## Results

Latency is in ms. "errors" means non-2xx responses plus timeouts, over the requests inside the
window. "requests" is summed over the runs. In every run, k6 sustained the offered 50 req/s per
workspace with no dropped iterations and no timeouts. A "–" means the runs did not record that
value (fields added for the second session).

### B1 — Interactive baseline (no bulk job)

| Workspace | p50 ms | p95 ms | p99 ms | max ms | errors | requests | Runs pass |
|---|---|---|---|---|---|---|---|
| W1 | 2.9 [2.9–3.0] | 8.2 [7.7–8.2] | 9.8 [9.6–10.1] | 16.1 [13.6–18.5] | 0.00% | 3003 | 3/3 |
| W2 | 2.9 [2.7–3.0] | 7.6 [7.4–7.8] | 9.5 [9.3–9.5] | 21.3 [18.4–35.5] | 0.00% | 3002 | 3/3 |

### B2 — 50,000-deal bulk move (2 workers, chunk 500, 2,000 rows/s)

| Config | Submit ms | Queue wait ms | First progress ms | Exec s | Rows/s | Chunks | Chunk p50 ms | Chunk p95 ms | Last chunk → completed ms | Moved | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|
| baseline | 178 [169–209] | 806 [661–865] | 857 [712–911] | 25.2 [25.2–25.2] | 1983 [1982–1983] | 100 | 47 [45–48] | 54 [54–57] | 210 [206–213] | 50000 | 3/3 |

| Config | WAL MB | HOT ratio bulk_jobs | HOT ratio bulk_job_items | HOT ratio opportunities |
|---|---|---|---|---|
| baseline | 85 [85–86] | 0.981 | 0.049 | 0.000 |

### B2 — Submission latency (POST /bulk-moves, client send to 202; workers stopped)

| Target | Deals | Mode | Submissions | p50 ms | p95 ms | max ms | Runs pass |
|---|---|---|---|---|---|---|---|
| small | 997 | idle | 3 | 33 | 36 | 36 | 3/3 |
| small | 997 | load | 3 | 53 | 56 | 56 | 3/3 |
| small | 997 | concurrent-2 | 6 | 33 | 37 | 37 | 3/3 |
| small | 997 | concurrent-4 | 12 | 38 | 49 | 49 | 3/3 |
| medium | 9498 | idle | 3 | 58 | 61 | 61 | 3/3 |
| medium | 9499 | load | 3 | 89 | 89 | 89 | 3/3 |
| medium | 9498 | concurrent-2 | 6 | 67 | 75 | 75 | 3/3 |
| medium | 9498 | concurrent-4 | 12 | 69 | 119 | 119 | 3/3 |
| full | 50000 | idle | 3 | 176 | 204 | 204 | 3/3 |
| full | 49997 | load | 3 | 229 | 233 | 233 | 3/3 |
| full | 50000 | concurrent-2 | 6 | 208 | 219 | 219 | 3/3 |
| full | 50000 | concurrent-4 | 12 | 218 | 411 | 411 | 3/3 |

### B3 / B4 — Same-workspace vs cross-workspace interference

| Scenario | Load on | p50 ms | p95 ms | p99 ms | max ms | errors | requests | 503 busy_retry | Bulk rows/s | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|
| No bulk job | W1 | 2.9 [2.9–3.0] | 8.2 [7.7–8.2] | 9.8 [9.6–10.1] | 16.1 [13.6–18.5] | 0.00% | 3003 | 0 | – | 3/3 |
| W1 job running (B3) | W1 | 1.6 [1.6–1.7] | 6.0 [5.8–6.3] | 8.7 [7.4–8.8] | 25.1 [16.4–26.5] | 0.00% | 3003 | 0 | 1985 [1983–1986] | 3/3 |
| No bulk job | W2 | 2.9 [2.7–3.0] | 7.6 [7.4–7.8] | 9.5 [9.3–9.5] | 21.3 [18.4–35.5] | 0.00% | 3002 | 0 | – | 3/3 |
| W1 job running (B4) | W2 | 1.6 [1.6–2.0] | 5.8 [5.6–6.3] | 7.3 [7.3–12.3] | 20.3 [11.7–96.9] | 0.00% | 3003 | 0 | 1986 [1983–1986] | 3/3 |

### B2 unpaced — 50,000-deal bulk move alone, pacing off (2 workers, chunk 500)

| Config | Submit ms | Queue wait ms | First progress ms | Exec s | Rows/s | Chunks | Chunk p50 ms | Chunk p95 ms | Last chunk → completed ms | Wall s | Moved | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| alone | 182 [178–243] | 773 [622–837] | 824 [688–874] | 2.2 [2.2–2.4] | 22502 [20747–22727] | 100 | 22 [21–22] | 27 [26–35] | 0 | 3.0 [2.8–3.2] | 50000 | 3/3 |

### B3 unpaced — same-workspace interference with and without pacing (load on W1, 50 req/s)

| Pacing | Deals drawn from | Scenario | p50 ms | p95 ms | p99 ms | max ms | errors | requests | Moves | Move p95 ms | Move p99 ms | 503 busy_retry | Targets | Skipped (modified) | Exec s | Rows/s | Wall s | Lock-timeout retries | Lock-wait samples | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| paced | all of W1 | b3 | 1.6 [1.6–1.7] | 6.0 [5.8–6.3] | 8.7 [7.4–8.8] | 25.1 [16.4–26.5] | 0.00% | 3003 | – | – | 9.6 [8.0–10.1] | 0 | 50000 | 20 [12–22] | 25.2 [25.2–25.2] | 1985 [1983–1986] | 26.0 [25.9–26.0] | 0 | 0 | 3/3 |
| off | all of W1 | b3-unpaced | 1.0 [0.9–1.3] | 4.2 [4.2–4.6] | 6.8 [5.2–14.9] | 8.7 [5.9–29.1] | 0.00% | 559 | 170 | 5.4 [4.8–8.1] | 6.8 [5.9–8.7] | 0 | 49996 [49995–50000] | 2 [0–3] | 2.2 [2.1–2.3] | 22290 [21813–23310] | 2.9 [2.8–3.4] | 0 | 0 | 5/5 |
| off | target set | b3-unpaced | 0.9 [0.8–1.1] | 3.6 [3.5–4.4] | 5.0 [4.7–6.6] | 8.2 [5.1–10.0] | 0.00% | 569 | 162 | 4.8 [4.0–6.6] | 8.2 [5.1–10.0] | 0 | 49965 [49958–49969] | 26 [19–35] | 2.3 [2.2–2.4] | 21839 [20940–22911] | 3.0 [2.9–3.0] | 0 | 0 | 5/5 |
| paced | target set | b3-unpaced | 1.6 [1.5–1.8] | 5.8 [5.6–6.8] | 8.2 [7.1–69.6] | 25.1 [10.5–196.6] | 0.00% | 6287 | 1782 | 7.2 [7.0–11.7] | 12.0 [7.8–76.8] | 0 | 49960 [49958–49973] | 168 [160–180] | 25.1 [25.1–25.2] | 1987 [1982–1989] | 25.8 [25.6–25.9] | 0 | 0 | 5/5 |

### B5 — Chunk-size sweep (2 workers, 2,000 rows/s, load on W1 and W2 at once)

| Chunk | Exec s | Rows/s | Chunk p50 ms | Chunk p95 ms | W1 p95 | W1 p99 | W2 p95 | W2 p99 | W1 503s | Lock-timeout retries | Lock-wait samples | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 100 | 26.0 [25.9–26.1] | 1926 [1913–1927] | 14 | 17 | 5.3 [5.1–5.5] | 7.4 [6.6–23.3] | 4.9 [4.6–5.2] | 6.5 [6.4–26.4] | 0 | 0 | 0 | 3/3 |
| 250 | 25.4 [25.4–25.4] | 1968 [1965–1969] | 25 [24–25] | 32 [31–33] | 5.4 [5.4–5.8] | 8.2 [6.9–8.5] | 5.3 [5.0–5.3] | 7.5 [6.5–8.4] | 0 | 0 | 0 | 3/3 |
| 500 | 25.2 [25.2–25.2] | 1983 [1983–1986] | 35 [34–40] | 46 [46–51] | 6.5 [6.1–6.8] | 9.5 [8.2–10.8] | 6.7 [6.1–6.7] | 9.0 [8.8–12.5] | 0 | 0 | 0 | 3/3 |
| 1000 | 25.1 [25.1–25.1] | 1992 [1991–1992] | 58 [57–60] | 72 [69–76] | 7.3 [7.2–7.6] | 9.2 [9.1–10.1] | 6.8 [6.7–6.9] | 8.5 [8.3–9.1] | 0 | 0 | 0 | 3/3 |
| 2000 | 25.1 [25.1–25.1] | 1994 [1993–1994] | 91 [88–92] | 107 [104–116] | 7.6 [7.4–7.6] | 9.9 [9.2–10.0] | 7.3 [7.0–7.3] | 9.3 [9.1–9.8] | 0 | 0 | 0 | 3/3 |

### B6 — Worker sweep (50k in W1 + whole-workspace jobs in W3–W6: 5 jobs, 63,240 deals; load on W2)

| Workers | Pacing | Makespan s | Aggregate rows/s | W1 exec s | W1 rows/s | W2 p95 | W2 p99 | W2 errors | W2 requests in window | Peak worker conns | Peak API conns | Lock waits | LWLock waits | IO waits | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | off | 3.1 [3.1–3.1] | 20646 [20380–20687] | 2.2 [2.2–2.3] | 22873 [21911–23234] | 3.8 [3.4–4.8] | 6.1 [5.4–6.8] | 0.00% | 413 | 1 | 2 [2–3] | 0 | 0 | 8 [5–11] | 3/3 |
| 1 | on | 32.2 [32.1–32.2] | 1964 [1962–1969] | 31.8 [31.8–31.9] | 1570 [1568–1572] | 5.8 [5.5–5.9] | 7.4 [7.1–8.1] | 0.00% | 4779 | 1 | 2 [2–4] | 0 | 1 [0–1] | 21 [21–28] | 3/3 |
| 2 | off | 3.2 [3.0–3.2] | 19887 [19874–20913] | 2.2 [2.2–2.3] | 22472 [22153–22655] | 3.9 [3.6–5.3] | 5.9 [4.1–6.8] | 0.00% | 336 | 2 | 2 | 0 | 1 [0–2] | 7 [6–9] | 3/3 |
| 2 | on | 26.0 [25.7–26.0] | 2430 [2429–2460] | 25.2 [25.1–25.2] | 1988 [1988–1989] | 5.4 [5.2–5.5] | 7.4 [7.1–7.6] | 0.00% | 3772 | 2 | 2 [2–4] | 0 | 0 [0–3] | 25 [16–28] | 3/3 |
| 4 | off | 2.6 [2.6–2.8] | 24110 [22378–24645] | 2.3 [2.2–2.4] | 21863 [21061–22371] | 3.9 [3.5–4.8] | 6.3 [4.2–7.5] | 0.00% | 345 | 4 | 2 | 0 | 1 [0–1] | 8 [7–8] | 3/3 |
| 4 | on | 25.8 [25.7–25.8] | 2455 [2451–2460] | 25.2 [25.1–25.2] | 1988 [1986–1988] | 5.3 [5.2–5.5] | 7.2 [6.9–8.7] | 0.00% | 3775 | 4 | 2 [2–5] | 0 | 1 [0–1] | 20 [17–26] | 3/3 |

### B7 / B8 — Kill and resume (signal at moved_count ≥ 30,000)

| Signal | Moved at signal | Moved after session ended | Signal → session ended ms | Signal → new lease ms | Signal → completed s | Attempts | Exec s | Wall s | Moved | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|
| SIGKILL | 30000 | 30500 | 171 [143–180] | 30118 [30067–30142] | 40.0 [39.9–40.0] | 1 | 55.2 [55.1–55.2] | 55.9 [55.9–56.0] | 50000 | 3/3 |
| SIGKILL-MID-CHUNK | 30500 | 30500 | 1633 [1632–1671] | 29570 [29528–29806] | 39.4 [39.4–39.6] | 1 | 55.1 [55.1–55.3] | 55.7 [55.7–55.9] | 50000 | 3/3 |
| SIGTERM | 30000 | 30500 | 175 [147–191] | 990 [955–1040] | 10.8 [10.8–10.9] | 0 | 25.9 [25.9–26.0] | 26.5 [26.4–26.7] | 50000 | 3/3 |
| SIGTERM-MID-CHUNK | 30500 | 31000 | 681 [679–723] | 1530 [1421–1550] | 11.1 [11.0–11.1] | 0 | 26.7 [26.7–26.7] | 27.5 [27.5–27.6] | 50000 | 3/3 |

### Correctness after every run

| Scenario | Runs | Invariant violations | Unexpected workspace changes | Stage-count mismatches | All checks pass |
|---|---|---|---|---|---|
| b1 | 6 | 0 | 0 | 0 | 6/6 |
| b2 | 3 | 0 | 0 | 0 | 3/3 |
| b2-submit | 36 | 0 | 0 | 0 | 36/36 |
| b2-unpaced | 3 | 0 | 0 | 0 | 3/3 |
| b3 | 3 | 0 | 0 | 0 | 3/3 |
| b3-unpaced | 15 | 0 | 0 | 0 | 15/15 |
| b4 | 3 | 0 | 0 | 0 | 3/3 |
| b5 | 15 | 0 | 0 | 0 | 15/15 |
| b6 | 18 | 0 | 0 | 0 | 18/18 |
| b7 | 6 | 0 | 0 | 0 | 6/6 |
| b8 | 6 | 0 | 0 | 0 | 6/6 |

## Interpretation

Each paragraph separates what was **observed** from how it is **interpreted**. Every observed value
is in the tables above or in the raw files.

**B2: the 50k move.**
- **Observed:**
  - 25.2 s of execution at 1,983 rows/s.
  - 100 chunks, p50 47 ms and p95 54 ms.
  - Submission took 178 ms to the 202. The first claim came 0.8 s after creation, and the first
    committed chunk 0.86 s after.
  - The job completed 0.21 s after the last chunk.
  - Each run yielded once at the 20 s time slice and was claimed again at once.
  - WAL was about 85 MB, about 1.7 KB per moved deal.
  - HOT ratios: 0% on opportunities, 98% on `bulk_jobs`, 5% on items.
- **Interpretation:**
  - Throughput is the 2,000 rows/s pacing target, less per-chunk overhead.
  - About 19% of execution is inside chunk transactions (100 × 47 ms of 25.2 s); the rest is
    pacing pauses.
  - The queue wait is consistent with the 1 s poll interval: workers find jobs only by polling.
  - Opportunities get no HOT updates because `stage_id` is indexed: a HOT update requires that no
    indexed column changes (DESIGN.md, Section 1).

**B2: submission.**
- **Observed:**
  - Idle: 33 ms, 58 ms and 176 ms for about 1k, 10k and 50k targets.
  - Under interactive load on W1: 229 ms for 50k.
  - With 4 concurrent 50k submissions, p50 was 218 ms and p95 411 ms.
  - Under load, the target counts differed slightly from 50,000 and 9,498 (49,997–49,999 and
    9,499).
- **Interpretation:**
  - With a submission pool of 2, the third and fourth submissions wait for a connection, which
    roughly doubles their latency.
  - The concurrent modes ran without interactive load, so this scenario does not show what the
    wait does to interactive traffic. The separate pool is meant to keep the two apart.
  - The changed counts are interactive moves that happened before the snapshot. The target set is
    the committed state at submission, as designed.

**B3 vs B4: same-workspace vs cross-workspace impact.** Observed: interactive tails barely moved
while W1's 50k job ran, in either workspace.

| Load on | p99 with no job | p99 during the job | max with no job | max during the job |
|---|---|---|---|---|
| W1 (B3, same workspace) | 9.8 ms | 8.7 ms | 16 ms | 25 ms |
| W2 (B4, cross-workspace) | 9.5 ms | 7.3 ms | 21 ms | 20 ms |

- **Observed:**
  - No request got `503 busy_retry`, no chunk hit `lock_timeout`, and there were no errors.
  - In B3, the interactive moves touched 12, 20 and 22 of the job's 50,000 targets after the
    snapshot. Those items were skipped with `modified_since_snapshot`, and the job still
    completed.
- **Interpretation:**
  - Manual edits won, as designed.
  - *Hypothesis:* the higher same-workspace max (25 ms against 16 ms) is a move occasionally
    waiting for a chunk that held its row. This was not traced per request.
  - At 50 req/s, neither same-workspace nor cross-workspace load was measurably harmed. This says
    nothing about heavier load.

**B2 unpaced and B3 unpaced: the same job without pacing.**
- **Observed:**
  - Alone, the 50k move took 3.0 s [2.8–3.2] from creation to completion: about 0.8 s waiting for
    a poll, then 2.2 s [2.2–2.4] of execution at 22,502 rows/s [20,747–22,727]. Chunks took 22 ms
    (p50), against 47 ms paced.
  - Under the B3 workload on W1, execution was again about 2.2 s. Interactive p95 was 4.2 ms
    [4.2–4.6] and p99 6.8 ms [5.2–14.9], over 559 requests in 5 runs (paced B3: p95 6.0,
    p99 8.7 over 3,003).
  - With moves and cursors drawn from the job's own target set, 19–35 of the target deals per run
    were moved by hand after the snapshot and skipped by the job. p95 was 3.6 ms and p99 5.0 ms
    over 569 requests, 162 of them moves.
  - In every unpaced run: no `503 busy_retry`, no lock-timeout retry, no sampled lock wait, no
    error, and every invariant held.
  - The paced target-set comparison (6,287 requests, 1,782 moves): p95 5.8 ms, p99 8.2 ms. One
    run of five had a p99 of 69.6 ms and a max of 197 ms; the other four had p99 7.1–8.7 ms and
    max 10.5–76.4 ms.
- **Interpretation:**
  - At 50 req/s on this machine, removing pacing did not measurably hurt the same workspace's
    interactive traffic. That is a statement about this light load, not a general one: the
    unpaced window holds about 110 requests per run, so its p99 rests on one or two requests.
  - The target-set workload exercised "manual edits win" (the skips), but it produced almost no
    row-lock contention. A chunk holds its 500 rows for about 22 ms, and only about 1% of the job's
    rows are in the in-flight chunk at any moment, so a random manual move rarely meets one. No
    move waited out the 2 s `lock_timeout`; to force waits, a test would have to aim moves at the
    chunk being processed.
  - *Hypothesis, not verified:* the paced outlier run is a scheduling or GC pause on the shared
    machine. It did not recur in the other four runs and no lock waits were sampled.
  - Lower latency during unpaced work is consistent with the baseline anomaly under
    [Limitations](#limitations); compare tails between configurations, not medians.

**B5: chunk size.**
- **Observed:**
  - Throughput was 1,926–1,994 rows/s for every size.
  - Chunk p50 grew from 14 ms at 100 to 91 ms at 2,000.
  - Interactive p95 rose with chunk size in both workspaces: W1 5.3 → 7.6 ms, W2 4.9 → 7.3 ms.
  - Median p99 stayed under 10 ms at every size. Single runs reached 10.1–26.4 ms; the two
    highest (23.3 and 26.4 ms) were at chunk 100.
  - There were no lock-timeout retries, no 503s and no sampled lock waits.
- **Interpretation:**
  - Pacing sets the throughput. Chunk 100 is the slowest because it pays the per-chunk cost five
    times as often as chunk 500.
  - W2 shares no rows with W1 and no lock waits were seen, so the p95 rise is not row-lock
    contention. *Hypothesis:* it is shared CPU and WAL; the two were not measured separately.
  - The differences are a few milliseconds at this load, so the default of 500 is unchanged.

**B6: workers and pacing.**
- **Observed:**
  - **Paced:** the makespan was 32.2 s with 1 worker, and 25.8–26.0 s with 2 or 4. With 1 worker,
    W1's own execution was 31.8 s.
  - **Unpaced:** W1's job ran at 21,863–22,873 rows/s (medians per worker count), and the
    63,240-deal workload of five jobs finished in 2.6–3.2 s; the aggregate was 19.9k–24.1k rows/s.
  - W2 p99 was 5.9–7.4 ms (medians) in every configuration.
  - Peak worker connections equalled the replica count, and API connections peaked at 5.
- **Interpretation:**
  - With 1 worker, W1's job shares the worker with the four small jobs through 20 s time slices.
  - A fourth worker adds nothing, because only five jobs exist and one workspace runs one job at
    a time.
  - Unpaced, more workers barely help, because the 50k W1 job dominates and runs on one worker by
    design.
  - Pacing costs about 11 times the throughput at this load, and removing it showed no
    interactive harm at 50 req/s, in another workspace (here) or the same one (B3 unpaced).
    Pacing is meant to bound what one job can take from the database under heavier, concurrent
    workloads, and that protection was **not measured** here. The default is kept as a
    conservative design choice, not because this benchmark showed it to be necessary.

**B7: SIGKILL.**
- **Observed:**
  - The job was taken over 29.5–30.1 s after the kill, with `attempts = 1`, and resumed. It
    completed 39.4–40.0 s after the kill (database clock).
  - Total execution was 55.1–55.3 s, against 25.2 s uninterrupted.
  - In the plain variant, the kill landed between chunks in all three runs, after one more chunk
    had committed (30,500).
  - In the mid-chunk variant, `moved_count` stayed at exactly 30,500 through the kill, the next
    owner was handed cursor 30,500, and the killed backend's session ended about 1.6 s after the
    signal.
  - In every run, no deal was moved twice, no transition was duplicated, the job completed
    50,000/50,000, and every invariant held.
- **Interpretation:**
  - Recovery is the 30 s lease plus at most one poll, and the extra execution time is that wait.
  - In the mid-chunk variant, the in-flight transaction rolled back: its lease renewal was written
    and chunk 62's compare-and-set was waiting on the held row.
  - The session ended when that lock wait ended and PostgreSQL found the client gone.

**B8: SIGTERM.**
- **Observed:**
  - The job was queued again with its lease cleared and `attempts = 0`, and another worker
    claimed it 0.96–1.55 s after the signal. It completed 10.8–11.1 s after the signal.
  - Total execution was 25.9–26.7 s, against 25.2 s uninterrupted.
  - In the mid-chunk variant, the signalled worker went from 30,500 to 31,000, yielded with reason
    `stop`, and the next owner was handed cursor 31,000.
  - Every run completed with every invariant true.
- **Interpretation:**
  - A graceful stop costs one poll interval, not a lease expiry.
  - The chunk in flight finishes before the job yields, as designed.

## Harness issues

Both were faults in the measurement harness, not the system. Each was fixed before the runs in the
tables, and the failed run is kept.

- **`docker stop` in the pinned SIGTERM variant (first session).** It blocks until the container
  exits, so the held row was released too late; the worker hit `lock_timeout` and, correctly,
  scheduled a job-level retry. The harness now sends SIGTERM with `docker kill --signal TERM`,
  releases the row, then waits for the exit.
- **A racy read in the pinned SIGTERM check (second session).** The check read `moved_count` after
  the signalled worker's session ended and expected 31,000. After a SIGTERM yield nothing waits for
  a lease, so in one run another worker had already claimed the job and committed a chunk: it read
  31,500. The handover itself was as documented (the next owner was handed cursor 31,000,
  `attempts = 0`, every invariant held). The check now judges the cursor handed to the next owner.
  Under the old check this happened in 1 of the 6 pinned SIGTERM runs made with the current
  harness. The run is in
  [`benchmark/results/excluded/`](benchmark/results/excluded/), and B8 was rerun with the fix.

## Limitations

- **One machine.** PostgreSQL, the API, the workers and k6 competed for the same 11 cores inside
  one VM. The load generator's own CPU use is part of every latency measured. Disk is a laptop SSD
  behind the VM's filesystem layer, with laptop fsync behaviour.
- **Other containers.** Idle containers of two unrelated projects were running throughout (under
  2% CPU each, about 2 GB RAM in total). They were not stopped.
- **Light interactive load, no saturation point.** 50 req/s per workspace, the design's target rate,
  is light for this hardware. The results show that bulk work did not hurt interactive traffic at
  this rate, not where it starts to. No run increased the load until something degraded.
- **Pacing hides most chunk-size and worker effects on throughput**, by design.
- **Short unpaced runs.** The unpaced runs (B2 unpaced, B3 unpaced, B6) show the raw rate (about
  22,000 rows/s for one job), but a 50k job executes for only about 2.2 s. Their latency windows
  hold about 110–140 requests per run, so their p99 rests on few samples.
- **Little row-lock contention was produced.** Even with moves aimed at the job's target set,
  manual moves rarely met a row of the in-flight chunk, and none waited out the 2 s
  `lock_timeout`, so `503 busy_retry` was never observed in a benchmark (the tests do force it).
- **Coarse wait sampling.** Wait events were sampled every 100 ms, so short waits can be missed.
  "0 Lock waits" means none was seen, not that none happened.
- **The baseline is not a clean lower bound on this machine.** Interactive p50 was lower while a
  bulk job ran (1.6 ms) than with no job (2.9 ms), consistently across runs. *Hypothesis, not
  verified:* CPU frequency and core scheduling on Apple silicon put an otherwise idle VM on slower
  cores. Compare the tails (p95/p99/max), not the medians.
- **WAL is measured cluster-wide**, so it includes the interactive moves of runs with load.
- **Three repetitions per configuration** give a range, not a confidence interval.

## Not measured

None of the following was tested. The results above should not be read as evidence about them:

- Throughput or latency on production hardware, cloud disks, or a database on another host with
  real network round trips.
- Interactive load beyond 50 req/s per workspace, more than two loaded workspaces, or the load at
  which bulk work starts to degrade interactive latency.
- Whether pacing prevents harm under heavy load, which is its purpose; and interactive latency
  when manual moves deliberately target the rows of the chunk in flight.
- More than five concurrent jobs, or more workers than workspaces with work.
- Long-running behaviour: hours of sustained jobs, vacuum and bloat of `bulk_job_items` and
  `stage_transitions`, and checkpoint interaction.
- Replication, failover, or a connection pooler between the services and PostgreSQL.
- Workspaces larger than 500,000 deals, or moves above the 50,000 cap.
