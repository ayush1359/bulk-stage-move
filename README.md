# Bulk Stage Move

An asynchronous, idempotent and resumable bulk stage move for up to 50,000 opportunities,
built on NestJS and PostgreSQL. PostgreSQL is the only coordinator: it holds the data, the job
queue, the checkpoints and the progress. There is no Redis, Kafka or scheduler.

> **Status: milestone M7 (progress and isolation).** The Part 1 API, idempotent bulk submission,
> progress with derived health (`GET /bulk-moves/:job_id`) and item inspection
> (`GET /bulk-moves/:job_id/items`) are in place. The worker fences every job-state write, recovers
> from crashes and failures (M6), and shares capacity fairly: 20s time slices, 2,000 rows/s pacing
> and one running job per workspace (T11). M8 adds the 500k benchmark dataset and the B1–B8
> benchmark suite; measured results are in [BENCHMARKS.md](BENCHMARKS.md).

## Prerequisites

- **Docker** with Compose v2 (Docker Desktop or OrbStack).
- **make**.
- Optional, to run checks on the host: **Node.js 24** (`.nvmrc`) and `npm ci`.

The default host ports are **3000** (API) and **5433** (PostgreSQL), both bound to `127.0.0.1`.
To use other ports, change `API_HOST_PORT` and `POSTGRES_HOST_PORT` in `.env`.

## One command

```sh
make demo
```

This runs the following steps in order and stops with a non-zero exit code at the first failure:

1. Creates `.env` from `.env.example` if it is missing, then builds the images.
2. Starts PostgreSQL and waits until it is healthy.
3. Applies pending migrations (`migrate`, a one-shot container).
4. Starts the API and **2 worker replicas**, and waits until all of them report healthy.
5. Seeds the development dataset (idempotent).
6. Runs the unit and integration tests in a container against the real PostgreSQL, then the
   stack checks against the running services.

The services keep running after the command finishes:

```sh
curl localhost:3000/health         # liveness
curl localhost:3000/health/ready   # readiness (checks PostgreSQL)
make logs                          # follow structured JSON logs
make down                          # stop and remove containers; keeps the database
make reset                         # also deletes the database volume
make demo-clean                    # reset, then demo: the from-scratch run
```

`make help` lists every target, including `migrate`, `migrate-status`, `seed`, `test`,
`test-stack`, `ps` and `check`.

## Processes

| Entry point | Role |
|---|---|
| `src/main.api.ts` | HTTP API: the Part 1 endpoints below, plus `GET /health` and `GET /health/ready`. Its pool has 5 connections. |
| `src/main.worker.ts` | Background worker with no HTTP server: one connection and one job loop per replica (see Worker below). |
| `src/cli/migrate.ts` | `up` (default) or `status`. |
| `src/cli/seed.ts` | Deterministic, idempotent development seed. |

All of these share one validated configuration (`src/config/config.ts`); an invalid value
stops the process at startup, with every problem listed. Each one logs JSON lines that carry
`process` and `instance`, and connects to PostgreSQL with
`application_name = bsm-<role>:<instance>`, so its connections can be identified in
`pg_stat_activity`. On SIGTERM or SIGINT a process finishes its shutdown hooks, closes its pool
and exits with code 0. A shutdown that fails or takes longer than `SHUTDOWN_TIMEOUT_MS` exits
with code 1, and a second signal forces an immediate exit.

## API (Part 1)

Every endpoint below requires `X-Workspace-Id`, a positive integer that names an existing
workspace. The header is the only source of tenancy: every query is scoped by it, and a
resource of another workspace answers exactly like a missing one (404, never 403).

| Endpoint | Success | Errors |
|---|---|---|
| `POST /opportunities` `{name, stage_id, owner_id, value_cents, status?}` | `201` with the opportunity (`version: 1`, `status` defaults to `open`) | `400 validation_failed`, `422 invalid_stage` |
| `POST /opportunities/:id/move` `{to_stage_id}` | `200 {opportunity, transition}`; moving to the current stage is a no-op with `transition: null` | `404 opportunity_not_found`, `422 invalid_stage`, `503 busy_retry`, `400 validation_failed` |
| `GET /stages/:stage_id/opportunities?limit=&after_id=` | `200 {data, next_cursor}`, ascending by id; `limit` 1–200, default 50 | `404 stage_not_found`, `400 validation_failed` |

Common errors are `400 invalid_workspace_header`, `404 workspace_not_found` and
`400 malformed_request` (unparseable JSON body or URL). Every error has the same shape:
`{"error": {"code", "message", "details"}}`; `details.fields` names each invalid field.
Unknown fields are rejected, and integers must be JSON numbers, not strings.

- **Move** runs one transaction: `SELECT … FOR UPDATE` on the opportunity (with a
  `lock_timeout` of 2s), a check that the destination stage is in the workspace, then an
  `UPDATE` that bumps `version` and an `INSERT` of one `manual` transition. If the row stays
  locked (for example by a bulk chunk), the client gets `503 busy_retry` and nothing is written.
- **Listing** is keyset pagination: `WHERE workspace_id = $1 AND stage_id = $2 AND id > $after
  ORDER BY id LIMIT limit + 1`, an in-order range scan of the `(workspace_id, stage_id, id)`
  index. `next_cursor` is the last id returned when another page exists, otherwise `null`.

With the seeded data (`make demo`), workspace 1 is "Acme Corp" (stages 1–6) and workspace 2 is
"Globex" (stages 7–10):

```sh
curl -s -H 'X-Workspace-Id: 1' 'localhost:3000/stages/1/opportunities?limit=2'
curl -s -H 'X-Workspace-Id: 1' -H 'content-type: application/json' \
     -d '{"to_stage_id": 2}' localhost:3000/opportunities/1/move
curl -s -H 'X-Workspace-Id: 1' -H 'content-type: application/json' \
     -d '{"name":"New deal","stage_id":1,"owner_id":101,"value_cents":250000}' localhost:3000/opportunities
curl -s -H 'X-Workspace-Id: 2' 'localhost:3000/stages/1/opportunities'   # 404: Acme's stage
```

## Bulk submission (`POST /bulk-moves`)

```sh
curl -s -i -H 'X-Workspace-Id: 1' -H 'Idempotency-Key: demo-001' -H 'content-type: application/json' \
     -d '{"destination_stage_id": 3, "filters": {"stage_ids": [1, 2], "statuses": ["open"]}}' \
     localhost:3000/bulk-moves
```

A `202` means the job row and its complete target set (`bulk_job_items`) committed together, in
one READ COMMITTED transaction on the API's submission pool. The target set is the committed
state visible when the materializing `INSERT … SELECT` starts. Deals created later are not
added, and deals edited later keep their snapshotted `expected_version` and stage.

- **Request:** `destination_stage_id` (required) and `filters` (optional; `{}` or omitted means
  the whole workspace). The filters are `stage_ids`, `owner_ids` and `statuses` (1–100 unique
  values each), `value_min_cents` and `value_max_cents` (inclusive), and `created_from`
  (inclusive) and `created_to` (exclusive), ISO-8601 with an explicit offset. All filters are
  ANDed. Deals already in the destination are excluded rather than rejected.
- **Response:** `{job_id, status, total_count, created_at, links}`. `status` is `queued`, or
  `completed` with `total_count: 0` when nothing matches.
- **Idempotency:** the `Idempotency-Key` header (1–255 characters, required) is unique per
  workspace, and the job row is the durable record. The same key with a canonically equal
  request returns the same job with its current state and `Idempotent-Replayed: true`. The same
  key with a different request is `422 idempotency_key_reused`. Rejections (400, 422) and
  timeouts commit nothing, so the key can be retried.
- **Canonical request hash:** SHA-256 over the destination plus filters, with keys sorted, arrays
  sorted, timestamps normalized to UTC and absent filters omitted. Key order, array order and
  equivalent timestamps do not change it.
- **Cap:** the materialization reads at most 50,001 rows. At 50,001 the whole transaction rolls
  back: `422 too_many_targets`.
- **Errors:** `400 missing_idempotency_key`, `400 validation_failed`, `422 invalid_destination`,
  `422 invalid_stage_filter`, `422 too_many_targets`, `422 idempotency_key_reused`, and `503
  submission_timeout`. The last one carries `details.outcome`: `not_committed` for a statement
  or lock timeout or a full pool, and `unknown` if the connection failed during COMMIT. Either
  way, retry with the same key.

| Setting | Default | Purpose |
|---|---|---|
| `API_SUBMISSION_POOL_MAX` | 2 | Submission pool size, separate from the interactive pool (5) |
| `SUBMISSION_ACQUIRE_TIMEOUT_MS` | 10000 | Longest wait for a free submission connection |
| `SUBMISSION_STATEMENT_TIMEOUT_MS` | 15000 | `statement_timeout` of the submission transaction (`lock_timeout` is 2s) |

## Job progress (`GET /bulk-moves/:job_id`)

```sh
curl -s -H 'X-Workspace-Id: 1' localhost:3000/bulk-moves/1
```

One SELECT on the interactive pool, of committed rows only: a chunk in flight is invisible until it
commits, and the read never waits for it. The job must belong to the header's workspace (else
`404 job_not_found`).

`{job_id, status, health, destination_stage_id, total, moved, skipped, failed, pending,
percent_complete, rate_per_sec, attempts, created_at, started_at, last_progress_at,
lease_expires_at, next_attempt_at, finished_at, last_error, blocked_by_job_id}`

- `pending = total − moved − skipped − failed`; `percent_complete = (moved + skipped + failed) / total`
  (100 for a zero-target job); `rate_per_sec = (moved + skipped + failed) / (last_progress_at − started_at)`.
- `next_attempt_at` is `available_at` while a job-level retry is pending; `last_error` is
  `{code, category, message}` of that failure, or of the failure that ended a failed job.
- `blocked_by_job_id`: for a queued job, the running job of its workspace (one at most).

**Health** is derived at read time, against the database clock, never stored. The first matching
rule wins:

| Health | Rule |
|---|---|
| `completed` / `failed` | The terminal status |
| `stalled` | Running and the lease has expired: the worker is presumed dead; the next claim recovers it |
| `stuck` | Not terminal and no progress for over 5 min (`coalesce(last_progress_at, created_at)`), except a queued job blocked by a healthy running job of its own workspace |
| `progressing` | Running with a live lease |
| `retrying` | Queued with `last_error` set: a job-level retry is pending (due or not) |
| `waiting` | Queued otherwise (new or yielded); in line, or waiting for its workspace's slot |

A committed chunk clears `last_error`, so a job that progressed and then yielded is `waiting`, not
`retrying`. Two points Section 9 leaves open were settled with the owner: the blocker exception in
`stuck`, and `progressing` covering a running job whose first chunk has not committed yet.

## Job items (`GET /bulk-moves/:job_id/items`)

```sh
curl -s -H 'X-Workspace-Id: 1' 'localhost:3000/bulk-moves/1/items?status=skipped&limit=100'
```

`{data: [{seq, opportunity_id, status, reason, processed_at}], next_cursor}`, in `seq` order.
`?status` (`pending`, `moved`, `skipped`, `failed`), `?after_seq` (the previous `next_cursor`) and
`?limit` (1–500, default 100). Keyset pagination over the `(job_id, seq)` primary key, never
OFFSET; `next_cursor` is null on the last page. `reason` is `modified_since_snapshot` or
`not_found` for skipped items and the SQLSTATE for failed ones. `404 job_not_found` for a job of
another workspace; `400 validation_failed` for a bad parameter.

## Worker

Each replica (`docker compose` runs 2) has one connection and one loop. The loop claims a job,
runs its chunks until the job completes, fails, yields or loses its lease, and polls every second
when idle.
PostgreSQL is the queue. `NOTIFY bulk_jobs` is sent after each submission as a hint; correctness
relies only on polling.

- **Claim:** `FOR UPDATE SKIP LOCKED` picks the oldest due queued job whose workspace has nothing
  running, or a running job whose lease expired (reclaiming it counts as an attempt). It sets a
  fresh random `lease_token` and a 30s lease. The unique index `bj_one_running_per_ws`
  guarantees one running job per workspace; a claimer that loses that race claims nothing.
- **Chunk:** each chunk is one READ COMMITTED transaction (lock timeout 2s, statement timeout 10s):
  - (a) **Fence:** renew the lease `WHERE lease_token = $token AND status = 'running'`. 0 rows
    means rollback, having written nothing.
  - (b) **Fetch:** the next 500 pending items after `cursor_seq`.
  - (c) **Compare-and-set:** move each deal only if its `version` and `stage_id` still equal the
    snapshot, so manual edits win.
  - (d) **Transitions:** one `bulk` transition per moved deal. The number inserted must equal the
    number moved, or the chunk rolls back.
  - (e) **Outcomes:** `moved`, or `skipped` with `modified_since_snapshot` or `not_found`. Only
    `pending` items change.
  - (f) **Progress:** counters from the rows actually changed, and the cursor.
  - (g) **Commit.**
- **Completion:** when no pending item follows the cursor, the job completes only if no item in
  the whole job is pending. Otherwise the cursor was wrong: it resets to 0 and the scan repeats.
- **Ownership:** every job-state write carries `lease_token = $token AND status = 'running'` and
  checks its row count: the fence and renewal, progress and cursor, completion, cursor reset, the
  job-level retry, the terminal failure and the yield. A worker whose token was replaced writes
  nothing.
- **Failure:** a failed chunk always rolls back whole, then the classification in
  `src/worker/failures.ts` decides what happens next. Driver-level retries do not exist (node-postgres
  never re-sends a query), so the worker is the only layer that retries.

  | Failure | What the worker does |
  |---|---|
  | `40P01` deadlock, `40001` serialization | Re-runs the chunk in a new transaction (fresh fence) up to 2 times, 20–200 ms jitter; then a job-level retry. Not an attempt |
  | `55P03` lock timeout, `57014` statement timeout | Job-level retry; the next slice runs at half the size that timed out, down to 50 |
  | `08xxx`, `57P01`, `53300`, socket errors, anything unknown | Job-level retry |
  | Class 23 from one row in the compare-and-set or the transition insert | Re-runs the chunk in row mode: one `SAVEPOINT` per item; the bad item becomes `failed` with `reason` = SQLSTATE, the rest proceed |
  | `23503` on the destination stage's own FK | Fails the job at once (job-fatal) |
  | Fence matches 0 rows / compare-and-set mismatch | Not errors: stop silently / item `skipped` |

- **Job-level retry:** `queued`, lease cleared, `attempts + 1`, `last_error`, and
  `available_at = now() + delay`, with full jitter: `max(250 ms, uniform(0, min(300 s, 1 s × 2^(attempt−1))))`.
- **MAX_ATTEMPTS = 8.** `attempts` counts reclaims after lease expiry and job-level retries; a
  first claim, an in-process retry and a yield do not count. A job is exhausted once
  `attempts > 8`: the retry that would make it 9 marks the job `failed` instead (recording 9),
  and a reclaim that makes it 9 fails it before running a chunk. Either way committed chunks stay
  committed, unprocessed items stay `pending`, and the job is never claimed again.
- **Smaller slices survive restarts:** `last_error` records `{message, code, category,
  chunk_size}`. At claim, a recorded `55P03`/`57014` makes the slice run at half of `chunk_size`
  (floor 50, never above the configured size), so the reduction applies to whichever worker claims
  the job next. Repeated timeouts keep halving. A yield or a failed chunk keeps the reduction; the
  first committed chunk clears `last_error`, so the slice after it runs at the configured size.
- **Why 9 runs:** Section 6 counts `attempts` only for reclaims and job-level retries (a first
  claim adds 0) and fails a job once `attempts > MAX_ATTEMPTS`; T6 expects `attempts = 1` after one
  crash. So `MAX_ATTEMPTS = 8` allows 8 counted interruptions after the first run.
- **SIGTERM:** the chunk in flight finishes (commits or rolls back), no other chunk starts, and the
  job yields: `queued`, `available_at = now()`, lease cleared, attempts unchanged. Another worker
  claims it on its next poll instead of waiting for the lease. A pacing pause is cut short.
- **Fairness (Section 10):** after each committed chunk of n items the worker sleeps
  `max(0, n / rate − elapsed)` (2,000 rows/s per job). Once it has held a job for the time slice
  (20s) it yields it at the next chunk boundary, through the same token-guarded write as SIGTERM.
  The yield re-queues at `now()`, so FIFO by `available_at` rotates jobs across workspaces whenever
  they outnumber workers; a job alone in the queue is simply claimed again. At most one job per
  workspace runs at a time (`bj_one_running_per_ws`), and global bulk concurrency is the replica
  count (2), set by deployment.
- **Lease fields:** every exit from `running` (completion, yield, retry, failure) clears
  `lease_token`, `lease_owner` and `lease_expires_at` together.
- **Crash:** a killed worker's open transaction is rolled back by PostgreSQL when its session
  ends. The job stays `running` until the lease expires; the next claim takes it with a new
  token and `attempts + 1` and continues from the pending items. There is no reaper.
- **Manual edits win:** the compare-and-set moves a deal only if its `version` and `stage_id`
  equal the snapshot. Every opportunity write bumps `version`, so a manual move, an edit or a
  deletion after the snapshot makes the item `skipped`. Both write paths use `lock_timeout = 2s`:
  a chunk blocked longer rolls back, and a manual move blocked longer gets `503 busy_retry`.
- **Test seams:** `processNextChunk` and `JobWorker` accept optional hooks (`beforeFence`,
  `afterFetch`, `beforeCommit`) that tests use to pause, inject errors, or terminate the backend.
  Production passes none. Child-process tests pin a real worker inside a chunk by holding one of
  its rows locked from a test session.

| Setting | Default | Purpose |
|---|---|---|
| `WORKER_CHUNK_SIZE` | 500 | Items per chunk transaction |
| `WORKER_LEASE_TTL_MS` | 30000 | Lease length, renewed at the start of every chunk |
| `WORKER_POLL_INTERVAL_MS` | 1000 | Wait between claim attempts when there is no work |
| `WORKER_TIME_SLICE_MS` | 20000 | How long a worker holds a job before yielding it |
| `WORKER_PACING_ROWS_PER_SEC` | 2000 | Row rate per job; a full chunk's pause must stay under half the lease |

Connections (Section 10): API interactive pool 5, API submission pool 2, worker 1 per replica, so
9 in total with 2 replicas. Bulk work never uses an interactive connection.

## Seed

`make seed` (part of `make demo`) loads a small development dataset (`src/seed/dev-dataset.ts`):
2 workspaces, 10 stages and 32 opportunities, with a range of owners, statuses, values and
creation dates. Rows are identified by natural keys (workspace name, stage position,
opportunity name), so re-running inserts nothing. Ids are never forced, so a clean database
always gets the same ids, and rows created through the API cannot collide with seeded ones.

## Migrations

Migrations are plain SQL files in `migrations/`, named `NNNN_snake_name.sql`, and only ever
applied forward. The runner (`src/migrations/runner.ts`) works as follows:

- It applies each file in its own transaction, together with the file's `schema_migrations`
  row, so a failed migration leaves no trace and the run exits with code 1.
- It holds an advisory lock, so concurrent runners apply each migration exactly once.
- It rejects an applied file that was later edited (checksum), an applied file that is missing
  from disk, and a pending version older than the newest applied one.

Files must not contain `BEGIN`/`COMMIT`, because the runner owns the transaction.

`0001_domain_schema.sql` creates the six domain tables of the architecture's Section 3.
Tenant integrity, idempotency, the lease invariant, one running job per workspace, item
terminality, progress accounting and one bulk transition per opportunity per job are all
database constraints. It differs from the Section 3 text in one place (F6): the `skipped`
branch of `bulk_job_items_reason_check` also requires `reason IS NOT NULL`, because a NULL
reason would otherwise satisfy the CHECK.

## Tests

```sh
make test          # unit + integration tests in the dev container (real PostgreSQL)
make test-stack    # checks against the running stack (after `make up`)
```

To run on the host, start the database with `make db`, then:

```sh
DATABASE_URL=postgres://bsm:bsm_local_dev_only@localhost:5433/bulk_stage_move npm test
npm run typecheck && npm run lint    # or: make check
```

Each integration test file creates its own scratch database (`bsm_test_*`) and drops it
afterwards, so tests run in parallel and never touch the development data. The process tests
run the compiled entry points (`dist/`) as real child processes, which is why `npm test` builds
first.

| Suite | Covers |
|---|---|
| `config.spec.ts`, `logger.spec.ts` | Validation, fail-fast with every problem listed, JSON log shape |
| `database.spec.ts` | Connectivity, server version, `application_name`, unreachable database |
| `api.spec.ts` | API boot, `/health`, `/health/ready` (200 when the database is up, 503 when it is down) |
| `worker.spec.ts` | Worker boot, one held connection, readiness file, clean release on close |
| `processes.spec.ts` | Real processes: SIGTERM/SIGINT gives exit 0, a signal during boot is handled, bad config or no database gives exit 1, and the compiled worker completes a submitted job |
| `migrations.spec.ts` | Clean-database apply, idempotent re-run, rollback of a failed migration, checksum and ordering guards, concurrent runners, CLI exit codes |
| `seed.spec.ts` | Development dataset: exact counts, re-run inserts nothing, the same ids on any clean database, no cross-workspace rows; refuses while migrations are pending, atomic, CLI exit codes |
| `workspace-scope.spec.ts` | The `X-Workspace-Id` guard on all three endpoints (400/404 cases), cross-workspace isolation (404, never 403; nothing written), the error envelope (unknown route, malformed JSON or URL, 413) |
| `opportunities-create.spec.ts` | Create: 201 shape, defaults, every validation rule and boundary, `422 invalid_stage` (missing or foreign stage), row stored in the header workspace with no transition |
| `opportunities-move.spec.ts` | Move: stage, version + 1 and exactly one `manual` transition; same-stage no-op; 404/422/400 cases; rollback when the transition insert fails; `503 busy_retry` after `lock_timeout`; concurrent moves serialized |
| `stage-listing.spec.ts` | Listing: ascending ids, default and bounded `limit`, cursor walk across pages with no duplicates or gaps, empty stage, isolation, 404/400 cases, index range scan with no sort |
| `schema.spec.ts` | Every domain constraint, asserted by SQLSTATE and constraint name: tenant FKs, lease, progress, items, transitions. Also the architecture's write sequence is admitted, and the catalog (tables, indexes, FKs, CHECKs) is exact |
| `bulk-canonical.spec.ts` | Canonical JSON and request hash (key order, array order, equivalent timestamps, omitted vs empty filters, determinism), every request validation rule, timestamp parsing, Idempotency-Key rules |
| `bulk-submission.spec.ts` | T1 (10 concurrent identical submissions, 5 rounds: one job, items present at every response), T2, replays, per-workspace keys, every filter and their AND, zero targets, isolation, snapshot semantics (later edits, in-flight edits), the unique-index wait (lock timeout, holder commits, holder rolls back), statement timeout, item-insert failure, COMMIT rejected, connection lost during COMMIT, submission-pool exhaustion |
| `bulk-cap.spec.ts` | 50,001 targets: 422 with nothing left behind; then the same key with 50,000 targets: 202 with a dense 1..50,000 sequence |
| `bulk-idempotency-order.spec.ts` | A replay is decided by key and hash before stage validation |
| `worker-claim.spec.ts` | Claim fields and attempts, future `available_at`, zero-target jobs never claimed, valid leases not taken, expired-lease reclaim fencing out the old owner, one running job per workspace, the 23505 lost race, T4 (20 concurrent claimers, 10 rounds) |
| `worker-chunk.spec.ts` | Single- and multi-chunk jobs (500/500/200), per-chunk durability, manual edits win, `not_found`, fencing, lease renewal, all-or-nothing on a mid-chunk failure, T8 (chunk applied twice; a pre-existing transition rolls the chunk back), T9 (invariant query after every chunk, cursor not trusted, completion CHECK) |
| `worker-loop.spec.ts` | End-to-end through the loop, idle stays healthy, stop finishes the chunk in flight, starts no other and yields, stop during an in-flight claim exits at once, two replicas across workspaces |
| `worker-concurrency.spec.ts` | T3 (stale worker A paused at `beforeFence`; B takes over; A's fence, retry-scheduling, failure, yield and progress writes all match 0 rows), T5 (`pg_terminate_backend` at `beforeCommit`: the chunk, counters, cursor and lease renewal roll back; a new owner completes the job), T7 (deals moved, renamed or deleted after the snapshot are skipped; a held row lock makes the CAS wait, re-check and skip), lock timeout on both write paths, statement timeout, `SET LOCAL` scoping |
| `worker-retry-policy.spec.ts` | The classification table row by row (class 23 only when attributed to a row step; 23503 job-fatal only on the destination FK), backoff values and cap, the 250 ms floor, jitter ranges, `attempts > 8`, chunk-size halving and its floor |
| `worker-recovery.spec.ts` | A real deadlock retried in a new transaction; injected 40001 twice (recovered) and three times (job-level retry); a lost lease ends retries; a poison chunk retried 8 times with backoff, then `failed` with committed work kept; a reclaim past MAX_ATTEMPTS fails before running; row mode (bad item `failed` with its SQLSTATE, no transition, the rest moved; a lock timeout inside row mode still rolls back everything); the destination FK fails the job at once; `55P03` halving 200 → 100 → 50 → 50 across new workers, and `57014` halving |
| `job-health.spec.ts` | Every health state, each precedence edge and boundary (5 min, lease expiring now), the blocker exception (healthy, stalled, stuck blocker) |
| `job-progress.spec.ts` | Progress through a job's life (new, zero-target, claimed, between chunks, completed, partially failed, mixed outcomes, retry scheduled and due, yield after a retry); a read during a chunk in flight neither waits nor sees uncommitted work; health from real rows; `/items` (default and maximum page, a 1,200-item walk with no duplicate or gap, status filters, empty pages, the primary-key plan, every invalid parameter); workspace isolation and 404/400 cases |
| `worker-fairness.spec.ts` | Time-slice yield (queued now, cursor kept, not an attempt, claimed at once by another worker); round-robin on one worker; T11 (2 workers, 4 jobs in A then 1 in B: B starts within one slice, never 2 running per workspace); pacing intervals and rate; stop() cutting a pause short; the pacing/lease config check; when the reduced chunk size resets; lease fields on every exit; T12 smoke (interactive p99 during a bulk job with the submission pool saturated, at most 5 interactive connections, 1 per worker) |
| `worker-process-recovery.spec.ts` | Real processes: T6 (SIGKILL mid-chunk at 3,000 of 5,000; the transaction rolls back; a new worker resumes after the lease expires with `attempts = 1`, no duplicate), SIGTERM (chunk in flight commits, the job yields with attempts unchanged and is claimed at once), a reduced chunk size surviving a process restart |
| `bench-dataset.spec.ts` | The benchmark dataset generator (W1 at 20,000 rows, W2–W6 full size): matches its spec, byte-identical for the same seed (ids included), different for another seed, ids interleaved and following creation time, recent months weighted, no cross-workspace rows; destructive operations refuse non-benchmark databases; reset from the template discards a run's changes |
| `bench-invariants.spec.ts` | The benchmark invariant checker passes on a correct job and catches each corruption: wrong counters, a completed job with a pending item, a missing or duplicated transition, a moved deal outside the destination with no transition, a foreign-workspace item, leftover lease fields, a write after completion; the CLI exits 0 and 1 |
| `bench-harness.spec.ts` | Harness helpers fail loudly (rejected submission, a job that fails or never finishes), windowed latency excludes outside requests, log parsing, stage-count arithmetic and workspace hashes catch real changes, and the recovery verdict from real database state after a backend killed mid-chunk |
| `stack/stack.stack.ts` | The running stack: migrated, API healthy over the network, 2 workers each holding 1 connection, seeded workspaces served and isolated (read-only), a zero-target submission replayed across runs |

## Benchmarks

```sh
make bench-seed      # benchmark PostgreSQL (own volume, port 5434) + the 517,500-row dataset, verified
make bench-b2        # one scenario (b1 b2 b2-submit b3 b4 b5 b6 b7 b8), REPS=3 by default
make bench-all       # every scenario (about 70 minutes)
make bench-report    # tables (median [min–max]) from benchmark/results/raw
make bench-verify    # invariant checks on the benchmark database; exits 1 on a violation
```

They run as a separate compose project, so the development stack and database are untouched.
The harness runs on the host (Node 24 and `npm ci`, plus Docker). Methodology, environment and
results: [BENCHMARKS.md](BENCHMARKS.md).

## Layout

```
src/
  main.api.ts, main.worker.ts   process entry points
  config/                       configuration loading and validation
  common/                       logger, lifecycle (signals), boot, CoreModule (config/logger/pool)
  database/                     pool and client factories
  api/                          API module, health controller, error envelope, validation
  workspaces/                   X-Workspace-Id guard
  opportunities/                Part 1 endpoints: controller, service, SQL repository
  stages/                       stage lookups
  bulk-moves/                   POST /bulk-moves (canonical hash, submission transaction, submission pool);
                                GET progress with derived health (job-health.ts) and /items
  worker/                       claim, chunk transaction (set and row mode), failure classification,
                                retry policy, lease-ending writes, job loop, worker module
  migrations/                   migration runner
  seed/                         seed steps and runner
  cli/                          migrate and seed commands
migrations/                     NNNN_name.sql files (0001: domain schema)
test/                           Jest suites; test/stack runs against the compose stack
benchmark/                      M8 tooling: dataset, scenarios, k6 script, invariant checker, report
                                (separate build: tsconfig.bench.json -> dist-bench/)
```
