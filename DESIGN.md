# Design

The decisions behind Bulk Stage Move and their trade-offs. The [README](README.md) covers running
it and the API; [BENCHMARKS.md](BENCHMARKS.md) covers the measurements.

**Shape.** There are two process types, the API and the worker, and PostgreSQL is the only
coordinator: data, queue, locks, checkpoints and progress. There is no broker, scheduler or
in-memory job state. A broker would make every submission a dual write (job row here, message
there) for no gain at this scale. The API records intent and freezes the target set; workers
apply it in short chunk transactions, and each chunk's commit is the checkpoint.

## 1. Data model and indexing

| Table | Role | Key points |
|---|---|---|
| `workspaces` | Tenant | |
| `stages` | Pipeline stages | `UNIQUE (workspace_id, position)`, `UNIQUE (workspace_id, id)` as the target of composite FKs |
| `opportunities` | Deals | PK `(workspace_id, id)`; `version` is bumped by every write; FK `(workspace_id, stage_id)` → stages |
| `stage_transitions` | Append-only history | One row per stage change, `manual` or `bulk`; composite FKs to the opportunity, both stages and the job |
| `bulk_jobs` | Job, idempotency record and progress | Counters, `cursor_seq`, lease (`lease_token`, `lease_expires_at`, `lease_owner`), `attempts`, `last_error`, `available_at` |
| `bulk_job_items` | The frozen target set | PK `(job_id, seq)`, with `seq` dense 1..total; `expected_version` and `from_stage_id` from the snapshot; `status` and `reason` |

**Tenant integrity lives in the schema.** Every cross-table reference is a composite foreign key
that includes `workspace_id`, so a transition, job or deal cannot point into another workspace,
whatever the application does. The opportunities PK is `(workspace_id, id)`, so that FK target
needs no extra index on the hottest table. `bulk_job_items.opportunity_id` has no FK on purpose:
the snapshot must outlive the row (an item whose deal no longer exists is `skipped` with
`not_found`).

**Invariants are constraints, so a bug fails loudly instead of corrupting data:**

- The lease: `running` holds exactly when token and expiry are both set.
- Counting: `moved + skipped + failed ≤ total`, and `= total` once completed; `finished_at` is set
  exactly for terminal jobs.
- Items: `processed_at` and `reason` agree with `status`.
- One running job per workspace: the unique partial index `bj_one_running_per_ws`.
- One bulk transition per (job, deal): the unique index `st_bulk_once`.
- The 50,000 cap: a CHECK on `total_count`.

**Indexes exist only for named queries:**

| Index | Query |
|---|---|
| `opp_ws_stage_id (workspace_id, stage_id, id)` | Stage listing (an in-order keyset range scan, no sort), and materialization by source stage |
| opportunities PK `(workspace_id, id)` | Manual move lock, CAS, FK target |
| `bj_queued (available_at, id) WHERE status = 'queued'` | Claim order |
| `bj_one_running_per_ws` | Per-workspace cap, and finding a queued job's blocker |
| items PK `(job_id, seq)` | Chunk fetch after the cursor, `/items` pages |
| `st_bulk_once` | Execution-level idempotency |

Owner, status, value and date filters are residual predicates. There are no indexes for them
until a measured filter mix justifies one. Indexing `stage_id` rules out HOT updates on
opportunities; the benchmark confirms 0% HOT there.

## 2. Bulk job submission

`POST /bulk-moves` runs one READ COMMITTED transaction on its own pool of 2 connections, with
`statement_timeout` 15 s and `lock_timeout` 2 s:

1. `INSERT` the job row `ON CONFLICT (workspace_id, idempotency_key) DO NOTHING`. This both
   claims the key and checks the destination, through the composite FK
   (`422 invalid_destination`).
2. Check that the stages in `filters.stage_ids` belong to the workspace (`422 invalid_stage_filter`).
3. Materialize the targets with one `INSERT … SELECT … ORDER BY stage_id, id LIMIT 50001`, which
   numbers them into `seq`.
4. If 50,001 rows came back, `ROLLBACK` and return `422 too_many_targets`. Otherwise set
   `total_count`; zero targets completes the job at once.
5. `COMMIT`, then return `202`.

**Idempotency.** The key is unique per workspace and the job row is the stored response. The
request hash is SHA-256 over a canonical form: destination plus filters, keys and arrays sorted,
timestamps normalized to UTC, absent filters omitted. A concurrent request with the same key
waits on the unique index; when the first one commits, the second re-reads the job by key.

- Same hash: the second request gets the job's current state, with `Idempotent-Replayed: true`.
- Different hash: `422 idempotency_key_reused`.
- The key is checked before anything that depends on mutable state, so a valid replay can't turn
  into an error after a stage changed.
- Rejections, timeouts and the cap roll everything back, so the key stays reusable.
- A connection lost during `COMMIT` returns `503 submission_timeout` with `outcome: unknown`.
  Retrying with the same key is safe either way.

**Snapshot semantics.** The target set is the committed state visible to the materializing
statement. Deals created later are not added; deals edited later keep their snapshotted version
and stage, so the worker skips them. A 202 therefore means the complete target set is durable.
The cost is a request that grows with the target count: 176 ms idle and 229 ms under load at
50,000 on the benchmark laptop. The cap bounds it. Going past the cap needs asynchronous
planning, which changes these semantics (Section 8).

## 3. Worker architecture

Each worker replica has one connection and one loop: claim a job, run chunks until the slice
ends, and poll every second when idle. The API sends `NOTIFY bulk_jobs` after a submission, but
no worker listens (LISTEN was optional in the architecture and was not built), so everything
relies on polling.

**Claim.** One statement picks the oldest due `queued` job whose workspace has nothing running,
or a `running` job whose lease expired. It locks that row `FOR UPDATE SKIP LOCKED`, and sets
`running`, a fresh random `lease_token` and a 30 s expiry; a reclaim adds 1 to `attempts`. SKIP
LOCKED lets concurrent claimers pass each other's rows instead of queueing. It is used only for
claiming, never for reading targets. If two claimers still pick two jobs of one workspace,
`bj_one_running_per_ws` fails the slower one with 23505: a lost race, which claims nothing.

**Chunk.** Each chunk is one READ COMMITTED transaction (`lock_timeout` 2 s, `statement_timeout`
10 s):

- **(a) Fence:** renew the lease `WHERE lease_token = $token AND status = 'running'`. This also
  locks the job row until commit. If 0 rows match, roll back having written nothing.
- **(b) Fetch:** the next 500 `pending` items after `cursor_seq`.
- **(c) CAS:** one `UPDATE` moves each deal whose `version` and `stage_id` still equal the
  snapshot, and bumps `version`.
- **(d) Transitions:** insert one `bulk` transition per moved deal. The count inserted must equal
  the count moved, or the chunk fails.
- **(e) Outcomes:** each pending item becomes `moved`, or `skipped` with `modified_since_snapshot`
  or `not_found`.
- **(f) Progress:** counters from the rows actually changed, `cursor_seq`, `last_progress_at`, and
  `last_error = NULL`.
- **(g) Commit.**

**State responsibilities.** Item `status` is the source of truth for what remains. The cursor
only makes the fetch cheap. A job completes only when a full check finds no pending item in the
whole job; if the cursor skipped some, it resets to 0 and the scan repeats. A wrong cursor costs a
rescan, never a skipped item. A chunk is all-or-nothing: moves, transitions, outcomes and
counters commit together or not at all.

## 4. Correctness and concurrency

- **Manual edits win.** Every opportunity write bumps `version`: create (1), the manual move (+1)
  and the bulk CAS (+1). The CAS requires both the snapshot version and the snapshot stage, so a
  deal touched after submission drops out and is skipped. The manual move locks the row
  (`SELECT … FOR UPDATE`, `lock_timeout` 2 s). When a chunk holds the row, the move waits; if it
  waits too long it gets `503 busy_retry` and writes nothing. When a user holds the row, the CAS
  waits, then re-checks its `WHERE` against the new version and skips the deal.
- **Per-deal idempotency.** Request idempotency alone cannot protect 50,000 writes across
  crashes. A deal moves only from its `pending` item, and `st_bulk_once` makes a second bulk
  transition for the same (job, deal) impossible. Test T8 applies a chunk twice: the second pass
  moves nothing, because the versions no longer match. A transition that already exists for a deal
  the chunk moves makes the counts disagree, and the chunk rolls back.
- **Fencing.** Every job-state write carries `lease_token = $token AND status = 'running'` and
  checks its row count: the fence, progress, completion, cursor reset, retry, failure and yield.
  A worker that paused past its lease and was replaced (T3) writes nothing; the new owner's token
  differs.
- **Bounded waits on both sides.** Both write paths use `lock_timeout` 2 s, so neither a user nor
  a chunk waits behind the other for long.

## 5. Recovery and retries

| Event | Behaviour |
|---|---|
| SIGTERM | The chunk in flight commits or rolls back, no other chunk starts, and the job yields: `queued`, `available_at = now()`, lease cleared, `attempts` unchanged. Another worker claims it on its next poll (about 1 s in B8) |
| SIGKILL or crash | PostgreSQL rolls back the open transaction when the session ends. The job stays `running` until its 30 s lease expires; the next claim takes it with a new token and `attempts + 1`, and resumes from the pending items. There is no separate reaper (about 30 s in B7) |
| `40P01` deadlock, `40001` serialization | Re-run the chunk in a new transaction (fresh fence) up to 2 times with 20–200 ms jitter, then a job-level retry. The in-process re-runs don't count as an attempt |
| `55P03` lock timeout, `57014` statement timeout | Job-level retry, with the next slice at half the failed chunk size (floor 50). The size is stored in `last_error`, so it survives restarts and applies to whichever worker claims the job |
| `08xxx`, `57P01`, `53300`, socket errors, unknown errors | Job-level retry |
| Class 23 from one row in step (c) or (d) | Re-run the chunk in row mode, with one savepoint per item. The bad item becomes `failed` with its SQLSTATE as `reason`; the rest proceed |
| `23503` on the destination stage's FK | Fail the job at once |

**A job-level retry** sets `queued`, clears the lease, adds 1 to `attempts`, records
`last_error`, and sets `available_at = now() + max(250 ms, uniform(0, min(300 s, 1 s × 2^(attempt−1))))`.
That is full jitter: retries happen at exactly one layer, because node-postgres never resends a
query.

**Attempts.** Reclaims and job-level retries count; a first claim, an in-process retry and a
yield do not. With `MAX_ATTEMPTS = 8`, a job is exhausted once `attempts > 8`, so it runs at most
9 times. The retry that would reach 9 fails the job instead, and a reclaim that reaches 9 fails
it before running a chunk.

**What failure means.** A failed job keeps its committed chunks. Unprocessed items stay
`pending`, and the job is never claimed again; there is no resume endpoint. A row-level failure
affects one item and the job continues. A job-level failure affects the slice and, after
exhaustion, the job.

## 6. Progress and observability

The counters are updated in the same transaction as the outcomes they count, so
`GET /bulk-moves/:id` reads one committed row and never waits on, or sees, a chunk in flight.
`pending = total − moved − skipped − failed`. Rate is processed items divided by
`(last_progress_at − started_at)`. The invariant checker run after every benchmark (8 queries for
rows that must not exist) verifies that counters match item rows, that every moved item has
exactly one transition, and that lease fields match status.

**Health is derived when read, against the database clock, and never stored.** It therefore
cannot drift from the job's real state. The first matching rule wins:

1. **`completed` / `failed`:** the terminal status.
2. **`stalled`:** running, but the lease has expired. The worker is presumed dead, and the next
   claim recovers the job automatically.
3. **`stuck`:** not terminal, and no progress for over 5 minutes, measured from
   `coalesce(last_progress_at, created_at)`. This needs a human. A queued job waiting behind a
   healthy running job of its own workspace is excepted.
4. **`progressing`:** running with a live lease.
5. **`retrying`:** queued with `last_error` set, meaning a job-level retry is pending.
6. **`waiting`:** queued otherwise. `blocked_by_job_id` names the job holding the workspace's
   slot, if any.

A slow job is `progressing` with a low `rate_per_sec`; a dead worker shows as `stalled` within
one lease; no work at all shows as `stuck` after 5 minutes. Every committed chunk clears
`last_error`, so `retrying` means "the last thing that happened was a failure". Two points the
architecture left open were settled with the owner: the blocker exception in rule 3, and
`progressing` covering a running job whose first chunk has not committed yet.

## 7. Workload isolation

- **Global concurrency is the worker replica count, 2.** It is enforced by deployment, not by
  the database.
- **One running job per workspace** (`bj_one_running_per_ws`), so one tenant's queue can't take
  every worker.
- **Bounded chunks:** 500 rows, so each transaction is short. The measured p50 is 47 ms.
- **Pacing:** after each chunk of n rows, sleep `max(0, n/2000 − elapsed)`, capping each job at
  2,000 rows/s. This bounds the WAL, CPU and lock pressure any single job adds.
- **Time slices:** a worker yields its job after 20 s through the same token-guarded write as
  SIGTERM. The job re-queues at `now()`, so FIFO by `available_at` rotates jobs across workspaces
  when they outnumber workers (T11).
- **Separate pools:** the API's interactive pool has 5 connections and its submission pool 2;
  each worker has 1, so 9 in total. Bulk work never uses an interactive connection, and a burst
  of submissions queues on its own pool.

**Limitations.**

- There are no weights: FIFO plus a cap of 1 per workspace treats a 50k job like a 50-deal one.
- Pacing is fixed, not adaptive to database health.
- The global limit is only as good as the deployment's replica count.
- Workspaces share CPU, WAL and buffers. In B5, W2's p95 rose with chunk size although it shares
  no rows with W1. No run found the load at which this starts to hurt (see BENCHMARKS.md).

## 8. Scaling

**10x: a 500k-deal move.** Submission-time materialization breaks first. 500k item rows in the
request transaction means a long request, and a long transaction that holds back vacuum; the cap
and its 422 prevent that today. Execution on one loop also gets long: at the paced 2,000 rows/s,
500k items take about 4 minutes (arithmetic, not measured; one unpaced job ran at about 22,000
rows/s on the benchmark laptop). The next steps are:

- Explicit asynchronous, paged planning. This is a product decision: the snapshot moves from
  submission time to planning time.
- Intra-job parallelism, with 2–4 workers on disjoint `seq` ranges under a per-workspace row-rate
  budget. This is the first point at which a separate chunk-claim table is justified.
- Partitioning `bulk_job_items` by `job_id` range, with retention, since 500k items per job are
  each written once and then become dead tuples.

**A 20M-opportunity workspace.**

- **Materialization:** scans of residual predicates over millions of rows, and B-trees that no
  longer fit in memory. Add composite indexes for the measured filter mix, BRIN on `created_at`,
  and hash-partition opportunities by `workspace_id`.
- **The shared database:** one tenant that large dominates buffers, WAL and vacuum whatever the
  throttling. Move it to its own database. That is possible because every table is
  workspace-scoped and integrity lives in composite FKs.
- **`stage_transitions`:** it grows forever. Range-partition it by `created_at` and archive cold
  partitions.
- **Submission cost:** half of the 50k materialization time is already the per-row FK trigger
  from items to the job, which is worth revisiting at that volume.

**With another week.** None of these exists, even partially:

- Measure first: production-like hardware, and a load that finds the saturation point this
  benchmark did not reach.
- **Cancellation:** a separate `cancel_requested_at` signal, `cancelled` item and job states,
  and cooperative stopping at a chunk boundary.
- **Retention:** for moved items and old jobs, keeping summaries and idempotency records.
- **A database-enforced global worker limit:** count live leases under an advisory lock.
- **Smarter pacing and fairness:** pacing that adapts to database health (lock waits, replication
  lag, interactive p99), and weighted fair queuing across workspaces.
- **API additions:** `If-Match` on the single-deal move, and LISTEN/NOTIFY to cut the measured
  0.8 s queue wait.

## Decisions recorded during the build

- **F6:** the `skipped` branch of the item reason CHECK also requires `reason IS NOT NULL`;
  otherwise a NULL reason passes it.
- **Idempotency before stage validation** (commit `5208280`): a replay is judged by key and hash
  alone.
- **Tuning:** the chunk size (500), pacing (2,000 rows/s), worker count (2) and pool sizes stay
  at their initial values. B5 and B6 showed only a few milliseconds of difference at the
  benchmark's load.
