### Summary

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
