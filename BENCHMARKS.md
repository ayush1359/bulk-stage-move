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
seeded dataset. Each configuration ran **3 times**, and tables show **median [min–max]** over the
runs; a single value means all runs agreed. All 96 runs passed every correctness check. Raw
per-run output, including the `EXPLAIN (ANALYZE, BUFFERS)` of every target statement, is in
[`benchmark/results/raw/`](benchmark/results/raw/). `make bench-report` regenerates every
result table from it, and the output matches this document.

**How to read the results.** The text keeps four kinds of statement apart:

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
| Application | The production image (`bulk-stage-move:local`, Node v24.22.3) built from commit `8bdc9f8`, through docker compose. No application code has changed since (`git diff 8bdc9f8 -- src migrations Dockerfile docker-compose.yml` is empty) |
| Topology | API ×1 (interactive pool 5, submission pool 2), worker ×2 (1 connection each) unless a run varies it |
| Load generator | k6 2.4.0 (`grafana/k6@sha256:3d8e5c7f…`), `constant-arrival-rate` (an open model), in a container on the same network and machine |
| Harness | Node v24.18.0 on the host (`benchmark/`, built to `dist-bench/`) |
| Also running | Idle containers of two unrelated projects (under 2% CPU each, about 2 GB RAM in total). They were not stopped |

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
- **Interactive workload** (the architecture's Section 14): 70% `GET /stages/:id/opportunities?limit=50&after_id=…`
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

| Scenario | Question | Configuration | Architecture Section 14 |
|---|---|---|---|
| B1 interactive baseline | Interactive latency with no bulk work | Load on W1, then on W2; no job | B3/B4 "without B1 running" |
| B2 50k bulk move | Execution time, throughput, chunk cost, WAL, HOT | W1 `full` target alone | B1 |
| B2 submission latency | How long `POST /bulk-moves` takes, separately from execution | small / medium / full; idle, under load, 2 and 4 concurrent; workers stopped | B2 |
| B3 same-workspace | Does a job hurt its own workspace's interactive traffic? | Load on W1 while W1's 50k job runs | B3 |
| B4 cross-workspace | Does a job hurt another workspace? | Load on W2 while W1's 50k job runs | B4 |
| B5 chunk-size sweep | Effect of chunk size on chunk duration, throughput and latency | Chunk 100, 250, 500, 1000, 2000; load on W1 and W2 | B5 |
| B6 worker sweep | Effect of the worker count and of pacing | 1, 2, 4 workers × pacing on/off; 5 jobs (65,500 deals); load on W2 | B6 |
| B7 SIGKILL | Crash recovery through lease expiry | Kill a worker at 30,000 moved | B7 |
| B8 SIGTERM | Graceful shutdown and yield | Signal a worker at 30,000 moved | B7 |
| After every run | Correctness | Invariant checks, workspace hashes, stage-count arithmetic | B8 |

The scenario numbers follow the M8 brief. The architecture document (the frozen design baseline,
not included in this repository) numbers the same
experiments differently, as the last column shows; all of them are covered. "Pacing off" is run
as 1,000,000 rows/s, because the configuration does not accept 0.

## Reproduce

Requirements: Docker, plus Node 24 and `npm ci` on the host. The harness drives docker for scaling,
SIGKILL and SIGTERM, and runs k6 in a container.

```sh
make bench-seed            # benchmark PostgreSQL + dataset, verified (kept if already built)
make bench-b1              # interactive baseline, W1 then W2           (REPS=3 by default)
make bench-b2              # the 50k move alone
make bench-b2-submit       # submission latency: 3 sizes × idle / load / 2 / 4 concurrent
make bench-b3              # load on W1 while W1's 50k job runs
make bench-b4              # load on W2 while W1's 50k job runs
make bench-b5              # chunk sizes 100, 250, 500, 1000, 2000 (load on W1 and W2)
make bench-b6              # 1, 2, 4 workers × pacing on/off
make bench-b7              # SIGKILL at 30,000 moved (as it lands, and pinned mid-chunk)
make bench-b8              # SIGTERM at 30,000 moved (as it lands, and pinned mid-chunk)
make bench-all             # all of the above (about an hour with REPS=3)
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
| `raw/<scenario>--<variant>--r<rep>.json` | One file per run (96): configuration, plans, job timings and chunk statistics, k6 latencies inside the window, database measurements, every check, `passed` |
| `raw/environment-<ms>.json` | Hardware, OS, Docker, PostgreSQL version and settings, Node versions, load generator and git commit, one per invocation (4). `git_commit` is the HEAD at run time, `8bdc9f8`. The harness was then uncommitted work, committed afterwards as `166a52e` |
| `dataset.json` | Dataset fingerprint, per-workspace distribution, generation timings, target counts |
| `summary.md` | The result tables, generated by `make bench-report` |

## Results

Latency is in ms. "errors" means non-2xx responses plus timeouts, over the requests inside the
window. "requests" is summed over the 3 runs. In every run, k6 sustained the offered 50 req/s per
workspace with no dropped iterations and no timeouts.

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

### B5 — Chunk-size sweep (2 workers, 2,000 rows/s, load on W1 and W2 at once)

| Chunk | Exec s | Rows/s | Chunk p50 ms | Chunk p95 ms | W1 p95 | W1 p99 | W2 p95 | W2 p99 | W1 503s | Lock-timeout retries | Lock-wait samples | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 100 | 26.0 [25.9–26.1] | 1926 [1913–1927] | 14 | 17 | 5.3 [5.1–5.5] | 7.4 [6.6–23.3] | 4.9 [4.6–5.2] | 6.5 [6.4–26.4] | 0 | 0 | 0 | 3/3 |
| 250 | 25.4 [25.4–25.4] | 1968 [1965–1969] | 25 [24–25] | 32 [31–33] | 5.4 [5.4–5.8] | 8.2 [6.9–8.5] | 5.3 [5.0–5.3] | 7.5 [6.5–8.4] | 0 | 0 | 0 | 3/3 |
| 500 | 25.2 [25.2–25.2] | 1983 [1983–1986] | 35 [34–40] | 46 [46–51] | 6.5 [6.1–6.8] | 9.5 [8.2–10.8] | 6.7 [6.1–6.7] | 9.0 [8.8–12.5] | 0 | 0 | 0 | 3/3 |
| 1000 | 25.1 [25.1–25.1] | 1992 [1991–1992] | 58 [57–60] | 72 [69–76] | 7.3 [7.2–7.6] | 9.2 [9.1–10.1] | 6.8 [6.7–6.9] | 8.5 [8.3–9.1] | 0 | 0 | 0 | 3/3 |
| 2000 | 25.1 [25.1–25.1] | 1994 [1993–1994] | 91 [88–92] | 107 [104–116] | 7.6 [7.4–7.6] | 9.9 [9.2–10.0] | 7.3 [7.0–7.3] | 9.3 [9.1–9.8] | 0 | 0 | 0 | 3/3 |

### B6 — Worker sweep (50k in W1 + whole-workspace jobs in W3–W6, 65,500 deals; load on W2)

| Workers | Pacing | Makespan s | Aggregate rows/s | W1 exec s | W1 rows/s | W2 p95 | W2 p99 | W2 errors | W2 requests in window | Peak worker conns | Peak API conns | Lock waits | LWLock waits | IO waits | Runs pass |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | off | 3.1 [3.1–3.1] | 20646 [20380–20687] | 2.2 [2.2–2.3] | 22873 [21911–23234] | 3.8 [3.4–4.8] | 6.1 [5.4–6.8] | 0.00% | 413 | 1 | 2 [2–3] | 0 | 0 | 8 [5–11] | 3/3 |
| 1 | on | 32.2 [32.1–32.2] | 1964 [1962–1969] | 31.8 [31.8–31.9] | 1570 [1568–1572] | 5.8 [5.5–5.9] | 7.4 [7.1–8.1] | 0.00% | 4779 | 1 | 2 [2–4] | 0 | 1 [0–1] | 21 [21–28] | 3/3 |
| 2 | off | 3.2 [3.0–3.2] | 19887 [19874–20913] | 2.2 [2.2–2.3] | 22472 [22153–22655] | 3.9 [3.6–5.3] | 5.9 [4.1–6.8] | 0.00% | 336 | 2 | 2 | 0 | 1 [0–2] | 7 [6–9] | 3/3 |
| 2 | on | 26.0 [25.7–26.0] | 2430 [2429–2460] | 25.2 [25.1–25.2] | 1988 [1988–1989] | 5.4 [5.2–5.5] | 7.4 [7.1–7.6] | 0.00% | 3772 | 2 | 2 [2–4] | 0 | 0 [0–3] | 25 [16–28] | 3/3 |
| 4 | off | 2.6 [2.6–2.8] | 24110 [22378–24645] | 2.3 [2.2–2.4] | 21863 [21061–22371] | 3.9 [3.5–4.8] | 6.3 [4.2–7.5] | 0.00% | 345 | 4 | 2 | 0 | 1 [0–1] | 8 [7–8] | 3/3 |
| 4 | on | 25.8 [25.7–25.8] | 2455 [2451–2460] | 25.2 [25.1–25.2] | 1988 [1986–1988] | 5.3 [5.2–5.5] | 7.2 [6.9–8.7] | 0.00% | 3775 | 4 | 2 [2–5] | 0 | 1 [0–1] | 20 [17–26] | 3/3 |

### B7 / B8 — Kill and resume (signal at moved_count ≥ 30,000)

| Signal | Moved at signal | Moved after session ended | Signal → session ended ms | Signal → new lease ms | Attempts | Exec s | Wall s | Moved | Runs pass |
|---|---|---|---|---|---|---|---|---|---|
| SIGKILL | 30000 | 30500 | 151 [138–195] | 30188 [30105–30251] | 1 | 55.2 [55.1–55.3] | 55.9 [55.8–55.9] | 50000 | 3/3 |
| SIGKILL-MID-CHUNK | 30500 | 30500 | 1662 [1660–1853] | 29631 [29570–29689] | 1 | 55.1 [55.1–55.1] | 55.9 [55.6–56.0] | 50000 | 3/3 |
| SIGTERM | 30000 | 30500 | 169 [143–179] | 1020 [982–1042] | 0 | 26.1 [26.0–26.1] | 26.9 [26.9–26.9] | 50000 | 3/3 |
| SIGTERM-MID-CHUNK | 30500 | 31000 | 711 [672–739] | 1532 [1467–1590] | 0 | 26.8 [26.8–26.8] | 27.6 [27.3–27.7] | 50000 | 3/3 |

### Correctness after every run

| Scenario | Runs | Invariant violations | Unexpected workspace changes | Stage-count mismatches | All checks pass |
|---|---|---|---|---|---|
| b1 | 6 | 0 | 0 | 0 | 6/6 |
| b2 | 3 | 0 | 0 | 0 | 3/3 |
| b2-submit | 36 | 0 | 0 | 0 | 36/36 |
| b3 | 3 | 0 | 0 | 0 | 3/3 |
| b4 | 3 | 0 | 0 | 0 | 3/3 |
| b5 | 15 | 0 | 0 | 0 | 15/15 |
| b6 | 18 | 0 | 0 | 0 | 18/18 |
| b7 | 6 | 0 | 0 | 0 | 6/6 |
| b8 | 6 | 0 | 0 | 0 | 6/6 |

B7 and B8 each run two variants:
- **As it lands:** the signal is sent the moment `moved_count` reaches 30,000.
- **Mid-chunk:** a test session holds the row of item 30,501, so the worker has committed exactly
  30,500 and is provably blocked inside its next chunk's transaction when the signal arrives.
  PostgreSQL reports it `active`, in a transaction.

The B7/B8 runs above were made after these variants were added. The first mid-chunk SIGTERM
attempt failed because of a harness bug: `docker stop` blocks until the container has exited, so
the row was released too late. The worker hit `lock_timeout` and, correctly, scheduled a job-level
retry. The harness now sends SIGTERM with `docker kill --signal TERM`, releases the row, and then
waits for the exit.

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
  - The queue wait is consistent with the 1 s poll interval, since no worker listens for NOTIFY.
  - Opportunities get no HOT updates because `stage_id` is indexed, as the architecture's index analysis (Section 11) predicts.

**B2: submission.**
- **Observed:**
  - Idle: 33 ms, 58 ms and 176 ms for about 1k, 10k and 50k targets.
  - Under interactive load on W1: 229 ms for 50k.
  - With 4 concurrent 50k submissions, p50 was 218 ms and p95 411 ms.
  - Under load, the target counts were 49,997 and 9,499 instead of 50,000 and 9,498.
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
  - **Unpaced:** one job ran at about 22,000 rows/s, and the 65,500-deal workload finished in
    2.6–3.2 s; the aggregate was 20.6k–24.1k rows/s.
  - W2 p99 was 5.9–7.4 ms (medians) in every configuration.
  - Peak worker connections equalled the replica count, and API connections peaked at 5.
- **Interpretation:**
  - With 1 worker, W1's job shares the worker with the four small jobs through 20 s time slices.
  - A fourth worker adds nothing, because only five jobs exist and one workspace runs one job at
    a time.
  - Unpaced, more workers barely help, because the 50k W1 job dominates and runs on one worker by
    design.
  - Pacing costs about 11 times the throughput at this load, and removing it showed no
    interactive harm at 50 req/s. Pacing is meant to protect the database under heavier,
    concurrent workloads, but that protection was **not measured** here. The default is unchanged
    on design grounds, not on evidence from this benchmark.

**B7: SIGKILL.**
- **Observed:**
  - The job was taken over 29.6–30.3 s after the kill, with `attempts = 1`, and resumed.
  - Total execution was 55.2 s, against 25.2 s uninterrupted.
  - In the plain variant, the kill landed between chunks in all three runs, after one more chunk
    had committed (30,500).
  - In the mid-chunk variant, `moved_count` stayed at exactly 30,500 through the kill, and the
    killed backend's session ended about 1.7 s after the signal.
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
    claimed it 1.0–1.6 s after the signal.
  - Total execution was 26.1 s, against 25.2 s uninterrupted.
  - In the mid-chunk variant, the signalled worker went from 30,500 to 31,000 before yielding. Its
    log shows `stop requested`, `chunk committed`, then `job yielded` with reason `stop`.
  - Every run completed with every invariant true.
- **Interpretation:**
  - A graceful stop costs one poll interval, not a lease expiry.
  - The chunk in flight finishes before the job yields, as designed.

## Limitations

- **One machine.** PostgreSQL, the API, the workers and k6 competed for the same 11 cores inside
  one VM. The load generator's own CPU use is part of every latency measured. Disk is a laptop SSD
  behind the VM's filesystem layer, with laptop fsync behaviour.
- **Other containers.** Idle containers of two unrelated projects were running throughout (under
  2% CPU each, about 2 GB RAM in total). They were not stopped.
- **Light interactive load, no saturation point.** 50 req/s per workspace, from the architecture,
  is light for this hardware. The results show that bulk work did not hurt interactive traffic at
  this rate, not where it starts to. No run increased the load until something degraded.
- **Pacing hides most chunk-size and worker effects on throughput**, by design.
- **Short unpaced runs.** The unpaced B6 runs show the raw rate (about 22,000 rows/s for one job),
  but they last only about 3 s. Their latency windows hold about 110–140 requests per run, so
  their p99 rests on few samples.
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
- Whether pacing prevents harm under heavy load, which is its purpose.
- More than five concurrent jobs, or more workers than workspaces with work.
- Long-running behaviour: hours of sustained jobs, vacuum and bloat of `bulk_job_items` and
  `stage_transitions`, and checkpoint interaction.
- Replication, failover, or a connection pooler between the services and PostgreSQL.
- Workspaces larger than 500,000 deals, or moves above the 50,000 cap.
