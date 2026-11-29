# Bulk Stage Move

An asynchronous bulk stage move for a CRM pipeline: one request moves up to 50,000 opportunities
to another stage, in the background. Submission is idempotent, a worker crash loses nothing,
progress is read from committed state, users' edits during the move take precedence, and other
traffic is not starved. It is built with NestJS and PostgreSQL, which is the only coordinator:
there is no Redis, Kafka or scheduler.

| Document | Contents |
|---|---|
| This README | What it does, how to run it, the API, commands, tests |
| [DESIGN.md](DESIGN.md) | Design decisions and trade-offs, failure handling, scaling |
| [BENCHMARKS.md](BENCHMARKS.md) | Dataset, method, measured results and their limits (one laptop) |

## What it solves

Moving thousands of deals at once must not double-apply when a client retries, must finish
correctly after a worker dies halfway, must show truthful progress, and must not overwrite a
change a user just made or slow down everyone else. The implementation covers:

| Requirement | How |
|---|---|
| Part 1: create a deal, move one (with a transition), list a stage with pagination, scoped by `X-Workspace-Id` | Three endpoints; keyset pagination; every query is scoped by workspace |
| Bulk move by stage, owner, status, value range and date range, up to 50,000, returning a job handle at once | `POST /bulk-moves` returns `202` with a job id; workers do the moves |
| Idempotency | `Idempotency-Key` + request hash, unique per workspace, stored in PostgreSQL |
| Resumability | Chunk commits are checkpoints; a killed worker's job is taken over after its lease expires |
| Observable progress | Committed counters, per-item outcomes, and a derived health (`progressing`, `stalled`, `stuck`, …) |
| Concurrent edits | The snapshot is frozen at submission; a deal changed since then is skipped, never overwritten |
| Workload isolation | One running job per workspace, chunking, pacing, time slices, separate connection pools |

**Out of scope:** UI, real authentication (the workspace header is trusted), cancellation,
deletion of any resource, editing fields other than stage, retention or cleanup of job data,
moves of more than 50,000, deployment and CI. DESIGN.md (Section 8) describes how the main ones
would be added.

## Architecture

```
            ┌────────────────────────── API process (NestJS) ────────────────────────┐
 client ──▶ │ interactive pool (5): create, move, list, progress, items              │
            │ submission pool  (2): POST /bulk-moves = one transaction: job + items  │
            └──────────────┬─────────────────────────────────────────────────────────┘
                           ▼
            ┌──────────────────────── PostgreSQL 17 ─────────────────────────────────┐
            │ opportunities, stages, stage_transitions        (domain data)          │
            │ bulk_jobs        queue, lease, counters, idempotency key               │
            │ bulk_job_items   frozen target set, one row per deal, with outcome     │
            └──────────────▲─────────────────────────────────────────────────────────┘
                           │ claim (FOR UPDATE SKIP LOCKED), then chunk transactions
            ┌──────────────┴──── worker processes (× 2, 1 connection each) ──────────┐
            │ fence lease → fetch 500 pending items → compare-and-set moves →        │
            │ transitions → item outcomes → counters → COMMIT;  pace, yield, retry   │
            └────────────────────────────────────────────────────────────────────────┘
```

- **API process** (`src/main.api.ts`): the HTTP endpoints. It never moves deals on behalf of a
  job. Bulk submissions use their own pool of 2 connections, so they can't take the 5
  interactive connections.
- **Worker process** (`src/main.worker.ts`): no HTTP server. Each replica runs one loop on one
  connection. Two replicas run by default; that is the global bulk concurrency.
- **PostgreSQL** is the source of truth and the queue: job rows are claimed with
  `FOR UPDATE SKIP LOCKED`, and progress lives in the same rows the chunks commit.
- **Snapshot at submission:** the API inserts the job and all of its target items in one
  transaction, so a `202` means the complete target set is durable. Deals created later are not
  added.
- **Chunks:** a worker applies 500 items per READ COMMITTED transaction. Moves, transitions,
  item outcomes and counters commit together or not at all.
- **Lease and fencing:** a claim issues a random `lease_token` with a 30 s lease. Every job write
  requires that token, so a worker that lost its lease writes nothing.
- **Manual edits win:** each move is a compare-and-set on the deal's `version` and stage from the
  snapshot. A deal edited since then is `skipped`, never overwritten.
- **Fairness:** at most one running job per workspace (a unique partial index), 2,000 rows/s
  pacing per job, and a 20 s time slice after which the job goes back in the queue.

The reasons and trade-offs are in [DESIGN.md](DESIGN.md).

## Setup

**Prerequisites:**

- **Docker** with Compose v2 (Docker Desktop or OrbStack).
- **GNU make.**
- Only for host-side checks and benchmarks: **Node.js 24** (`.nvmrc`), then `npm ci`.

Everything else, including PostgreSQL 17 and Node for the services, runs in containers. The host
ports are 3000 (API) and 5433 (PostgreSQL), bound to `127.0.0.1`.

**One command** from a clean clone:

```sh
git clone <repo-url> bulk-stage-move && cd bulk-stage-move
make demo
```

`make demo` stops at the first failing step. In order, it:

1. Creates `.env` from `.env.example` if it is missing, and builds the images.
2. Starts PostgreSQL and waits until it is healthy.
3. Applies pending migrations.
4. Starts the API and 2 worker replicas, and waits until they are healthy.
5. Seeds a small development dataset; this is idempotent.
6. Runs the unit and integration tests in a container against real PostgreSQL, then the checks
   against the running stack.

The services keep running afterwards on `http://localhost:3000`.

| To | Run |
|---|---|
| Stop the containers and keep the data | `make down` |
| Stop and delete the database volume | `make reset` |
| Run from an empty database | `make demo-clean` (`reset`, then `demo`) |

**Configuration.** `.env` (created from `.env.example`, git-ignored) sets the local database
credentials, the host ports (`POSTGRES_HOST_PORT`, `API_HOST_PORT`), `WORKER_REPLICAS` and
`LOG_LEVEL`. The processes validate their environment at startup; an invalid value stops the
process, and every problem is listed (`src/config/config.ts`).

| Variable | Default | Meaning |
|---|---|---|
| `API_DB_POOL_MAX` | 5 | API interactive pool |
| `API_SUBMISSION_POOL_MAX` | 2 | API submission pool |
| `SUBMISSION_ACQUIRE_TIMEOUT_MS` | 10000 | Longest wait for a submission connection (then `503`) |
| `SUBMISSION_STATEMENT_TIMEOUT_MS` | 15000 | `statement_timeout` of the submission transaction |
| `WORKER_DB_POOL_MAX` | 1 | Connections per worker |
| `WORKER_CHUNK_SIZE` | 500 | Items per chunk transaction |
| `WORKER_LEASE_TTL_MS` | 30000 | Lease length, renewed by every chunk |
| `WORKER_POLL_INTERVAL_MS` | 1000 | Idle wait between claim attempts |
| `WORKER_TIME_SLICE_MS` | 20000 | How long a worker holds a job before yielding it |
| `WORKER_PACING_ROWS_PER_SEC` | 2000 | Row rate per job. A full chunk's pause must stay under half the lease |
| `SHUTDOWN_TIMEOUT_MS` | 10000 | Longest graceful shutdown before exit code 1 |

`docker-compose.yml` passes only the database URL, `LOG_LEVEL` and `SHUTDOWN_TIMEOUT_MS` to the
services, so in the compose stack the other variables take their defaults. The benchmark stack
also passes `WORKER_CHUNK_SIZE`, `WORKER_PACING_ROWS_PER_SEC` and `WORKER_TIME_SLICE_MS`
(`benchmark/compose.bench.yml`).

Fixed in code, not configurable:

- `lock_timeout` 2 s on both write paths, and `statement_timeout` 10 s per chunk.
- The 50,000 cap.
- `MAX_ATTEMPTS` 8, and 2 in-process transaction retries.
- The 50-row floor when a timeout halves the chunk size.
- The 5-minute threshold for `stuck`.

## API

Every endpoint except `/health` needs `X-Workspace-Id`, a positive integer naming an existing
workspace. It is the only source of tenancy. A resource of another workspace answers exactly like
a missing one (`404`, never `403`).

**Conventions:**

- **Errors** always have the shape `{"error": {"code", "message", "details"}}`.
  `400 validation_failed` lists every invalid field in `details.fields`.
- **Bodies:** unknown fields are rejected, and integers must be JSON numbers (`"1"` is not `1`).
- **Errors every endpoint can return:** `400 invalid_workspace_header`, `404 workspace_not_found`,
  and `400 malformed_request` for unparseable JSON or a bad URL encoding.
- **Timestamps** are ISO-8601 UTC strings.

The examples below were run in this order right after `make demo-clean`, and the outputs are
what they returned. On a fresh database the ids match; the timestamps will differ. With the seed data, workspace 1 is "Acme Corp" (stages
1–6) and workspace 2 is "Globex" (stages 7–10).

### Health

| | |
|---|---|
| `GET /health` | `200 {"status":"ok"}`, liveness only, never touches the database |
| `GET /health/ready` | `200 {"status":"ok","checks":{"database":"up"}}`, or `503` with `"database":"down"` |

### `POST /opportunities`: create an opportunity

Body: `name` (1–200 characters), `stage_id`, `owner_id` (positive integers), `value_cents` (≥ 0)
and, optionally, `status`: `open` (the default), `won`, `lost` or `abandoned`.

```sh
curl -s -H 'X-Workspace-Id: 1' -H 'content-type: application/json' \
     -d '{"name":"New deal","stage_id":1,"owner_id":101,"value_cents":250000}' \
     localhost:3000/opportunities
```

```json
{"id":33,"stage_id":1,"owner_id":101,"name":"New deal","value_cents":250000,"status":"open",
 "version":1,"created_at":"2026-11-29T08:23:15.713Z","updated_at":"2026-11-29T08:23:15.713Z"}
```

`201` returns the opportunity, with `version: 1`; no transition is written. Errors:
`400 validation_failed`, and `422 invalid_stage` when the stage is not in this workspace.

### `POST /opportunities/:id/move`: move one opportunity

Body: `{"to_stage_id": <id>}`.

```sh
curl -s -H 'X-Workspace-Id: 1' -H 'content-type: application/json' \
     -d '{"to_stage_id": 2}' localhost:3000/opportunities/33/move
```

```json
{"opportunity":{"id":33,"stage_id":2,"owner_id":101,"name":"New deal","value_cents":250000,
  "status":"open","version":2,"created_at":"2026-11-29T08:23:15.713Z","updated_at":"2026-11-29T08:23:15.733Z"},
 "transition":{"id":1,"opportunity_id":33,"from_stage_id":1,"to_stage_id":2,"source":"manual",
  "created_at":"2026-11-29T08:23:15.733Z"}}
```

`200` returns `{opportunity, transition}`. The move locks the row, bumps `version` and writes
exactly one `manual` transition, in one transaction. Moving to the current stage is a no-op:
`200` with `transition: null` and no version change.

Errors:

- `404 opportunity_not_found`
- `422 invalid_stage`
- `400 validation_failed`
- `503 busy_retry`: the row stayed locked for 2 s, for example by a bulk chunk. Nothing was
  written, so retry.

### `GET /stages/:stage_id/opportunities`: list a stage

Query: `limit` (1–200, default 50) and `after_id` (the previous page's `next_cursor`).

```sh
curl -s -H 'X-Workspace-Id: 1' 'localhost:3000/stages/1/opportunities?limit=2'
```

```json
{"data":[{"id":1,"stage_id":1,"owner_id":101,"name":"Acme Corp deal 001","value_cents":50000,"status":"open",
          "version":1,"created_at":"2025-07-01T00:00:00.000Z","updated_at":"2025-07-01T00:00:00.000Z"},
         {"id":7,"stage_id":1,"owner_id":103,"name":"Acme Corp deal 007","value_cents":275000,"status":"open",
          "version":1,"created_at":"2025-08-24T00:00:00.000Z","updated_at":"2025-08-24T00:00:00.000Z"}],
 "next_cursor":7}
```

`200` returns `{data, next_cursor}`, ascending by id. This is keyset pagination, not OFFSET: each
page continues after the last id seen. `next_cursor` is `null` on the last page. Errors: `404 stage_not_found`
(a stage of another workspace too) and `400 validation_failed`.

### `POST /bulk-moves`: submit a bulk move

**Headers:** `Idempotency-Key` is required, 1–255 characters, and unique per workspace.

**Body:** `destination_stage_id` is required. `filters` is optional; omitted or `{}` means every
opportunity in the workspace. All filters are ANDed:

| Filter | Type |
|---|---|
| `stage_ids`, `owner_ids` | 1–100 unique positive integers |
| `statuses` | A non-empty set of `open`, `won`, `lost`, `abandoned` |
| `value_min_cents`, `value_max_cents` | Integers ≥ 0, inclusive |
| `created_from` (inclusive), `created_to` (exclusive) | ISO-8601 with an explicit offset, e.g. `2026-01-01T00:00:00Z` |

Deals already in the destination are excluded.

```sh
curl -s -i -H 'X-Workspace-Id: 1' -H 'Idempotency-Key: demo-001' -H 'content-type: application/json' \
     -d '{"destination_stage_id": 3, "filters": {"stage_ids": [1, 2], "statuses": ["open"]}}' \
     localhost:3000/bulk-moves
```

```
HTTP/1.1 202 Accepted
{"job_id":3,"status":"queued","total_count":6,"created_at":"2026-11-29T08:23:15.773Z",
 "links":{"self":"/bulk-moves/3","items":"/bulk-moves/3/items"}}
```

`202` means the job and its complete target set committed. `status` is `queued`, or `completed`
with `total_count: 0` when nothing matched.

**Replays:**

- The same key with an equivalent request (key order, array order and timestamp offsets don't
  matter) returns the same job in its current state, with `Idempotent-Replayed: true`.
- The same key with a different request is `422 idempotency_key_reused`.

| Status | Code | Meaning |
|---|---|---|
| 400 | `missing_idempotency_key`, `validation_failed` | Bad header or body |
| 422 | `invalid_destination`, `invalid_stage_filter` | A stage is not in this workspace |
| 422 | `too_many_targets` | More than 50,000 matches (`details.max`). Nothing is kept |
| 422 | `idempotency_key_reused` | The key was used for a different request |
| 503 | `submission_timeout` | `details.outcome` is `not_committed` (a timeout or a full pool) or `unknown` (the connection failed during COMMIT) |

After any 400, 422 or `not_committed` 503, nothing was written and the key is still unused.
After `unknown`, retry with the same key to get the job if it was created.

### `GET /bulk-moves/:job_id`: progress

```sh
curl -s -H 'X-Workspace-Id: 1' localhost:3000/bulk-moves/3
```

```json
{"job_id":3,"status":"completed","health":"completed","destination_stage_id":3,
 "total":6,"moved":6,"skipped":0,"failed":0,"pending":0,"percent_complete":100,"rate_per_sec":400,
 "attempts":0,"created_at":"2026-11-29T08:23:15.773Z","started_at":"2026-11-29T08:23:16.707Z",
 "last_progress_at":"2026-11-29T08:23:16.722Z","lease_expires_at":null,"next_attempt_at":null,
 "finished_at":"2026-11-29T08:23:16.744Z","last_error":null,"blocked_by_job_id":null}
```

Every value comes from committed rows. A chunk in flight is invisible until it commits, and the
read never waits for it.

| Field | Meaning |
|---|---|
| `status` | `queued`, `running`, `completed` or `failed` |
| `pending` | `total − moved − skipped − failed` |
| `percent_complete` | `(moved + skipped + failed) / total`; 100 for a zero-target job |
| `rate_per_sec` | Processed items per second between `started_at` and `last_progress_at`; `null` before any progress |
| `attempts` | Reclaims after a crash plus job-level retries |
| `next_attempt_at` | When a pending retry becomes due |
| `last_error` | `{code, category, message}` of the last failure |
| `blocked_by_job_id` | The running job of the same workspace that a queued job waits for |

`health` is derived at read time from the database clock. The first matching rule wins:

| `health` | Rule |
|---|---|
| `completed`, `failed` | The terminal status |
| `stalled` | Running, but the lease expired: the worker is presumed dead, and the next claim recovers the job |
| `stuck` | Not terminal and no progress for over 5 minutes, unless it is queued behind a healthy running job of its own workspace |
| `progressing` | Running with a live lease |
| `retrying` | Queued after a failure, with a job-level retry pending |
| `waiting` | Queued otherwise: new, yielded, or waiting for its workspace's slot |

Error: `404 job_not_found`, including for a job of another workspace.

### `GET /bulk-moves/:job_id/items`: item outcomes

Query: `status` (`pending`, `moved`, `skipped` or `failed`), `limit` (1–500, default 100) and
`after_seq` (the previous `next_cursor`).

```sh
curl -s -H 'X-Workspace-Id: 1' 'localhost:3000/bulk-moves/3/items?limit=2'
```

```json
{"data":[{"seq":1,"opportunity_id":1,"status":"moved","reason":null,"processed_at":"2026-11-29T08:23:16.722Z"},
         {"seq":2,"opportunity_id":7,"status":"moved","reason":null,"processed_at":"2026-11-29T08:23:16.722Z"}],
 "next_cursor":2}
```

Items come back in `seq` order, a keyset walk of the `(job_id, seq)` primary key. `reason` is:

- `modified_since_snapshot` or `not_found` for skipped items.
- The SQLSTATE for failed items.
- `null` otherwise.

Errors: `404 job_not_found` and `400 validation_failed`.

## Commands

`make help` lists every target. The **Host** column marks the targets that need Node 24 and
`npm ci` on the host; the rest need only Docker and make.

| Target | Host | What it does |
|---|---|---|
| `make demo` | | Build, start, migrate, seed, then run every test (see Setup) |
| `make demo-clean` | | `make reset`, then `make demo` |
| `make env` | | Create `.env` from `.env.example` if it is missing (every compose target does this) |
| `make build` | | Build the runtime and dev images |
| `make up` | | Start PostgreSQL, migrate, and start the API and workers |
| `make db` | | Start PostgreSQL only |
| `make migrate` | | Apply pending migrations |
| `make migrate-status` | | List applied and pending migrations |
| `make seed` | | Load the small development dataset (idempotent) |
| `make test` | | Unit and integration tests in a container (real PostgreSQL, scratch databases) |
| `make test-stack` | | Checks against the running stack (after `make up`) |
| `make ps` | | Service status |
| `make logs` | | Follow the services' JSON logs |
| `make down` | | Stop and remove the containers; keep the database |
| `make reset` | | Stop and delete the database volume |
| `make check` | ✓ | Type-check and lint |
| `make bench-*` | ✓ | Benchmarks: seed, run, report, verify, reset, stop; the full list is in [BENCHMARKS.md](BENCHMARKS.md#reproduce) |

**Migrations** are forward-only SQL files in `migrations/`. `0001_domain_schema.sql` holds the
whole schema. The runner (`src/migrations/runner.ts`) applies each file in its own transaction
under an advisory lock. It rejects an applied file that was later edited (checksum), one missing
from disk, and an out-of-order version.

**The development seed** (`src/seed/dev-dataset.ts`) has 2 workspaces, 10 stages and 32
opportunities. Rows are found by natural keys, so a re-run inserts nothing and a clean database
always gets the same ids.

## Tests

```sh
make test                      # in the dev container, against real PostgreSQL
npm run typecheck && npm run lint
```

To run on the host, start the database with `make db`, then:

```sh
DATABASE_URL=postgres://bsm:bsm_local_dev_only@localhost:5433/bulk_stage_move npm test
```

Each integration file creates and drops its own scratch database (`bsm_test_*`), so files run in
parallel and never touch the development data. The process tests run the compiled entry points as
real child processes, which is why `npm test` builds first. Tests T1–T12 refer to the
architecture's test plan.

| Suite | Covers |
|---|---|
| `config`, `logger`, `database`, `api`, `worker`, `processes` | Config validation; JSON logs; connectivity; health endpoints; real processes (SIGTERM/SIGINT exit 0, boot failures exit 1, the compiled worker completes a job) |
| `migrations`, `seed`, `schema` | Clean apply, re-run, rollback, checksum and ordering guards, concurrent runners; seed determinism; every domain constraint by SQLSTATE and name, and the exact catalog |
| `workspace-scope`, `opportunities-create`, `opportunities-move`, `stage-listing` | The workspace guard and isolation (404, nothing written); create validation; the move's version bump and single transition, no-op, `503 busy_retry`, serialized concurrent moves; keyset pages with no gaps and the index plan |
| `bulk-canonical`, `bulk-submission`, `bulk-cap`, `bulk-idempotency-order` | Canonical hash; T1 (10 concurrent identical submissions give one job), T2, replays, every filter, snapshot semantics, timeouts, COMMIT failures, pool exhaustion; the 50,001 cap; replay judged before stage validation |
| `worker-claim`, `worker-chunk`, `worker-loop` | Claim rules, the lost race, T4 (20 concurrent claimers); chunk atomicity, manual edits win, fencing, T8 (a chunk applied twice), T9 (invariant query after every chunk); the loop, stop, two replicas |
| `worker-concurrency`, `worker-retry-policy`, `worker-recovery`, `worker-process-recovery` | T3 (stale worker writes nothing), T5 (backend killed before COMMIT), T7 (edits after the snapshot are skipped); the classification table and backoff; deadlock retry, exhaustion, row mode, chunk halving; T6 (real SIGKILL mid-chunk, then resume) and SIGTERM yield |
| `job-health`, `job-progress`, `worker-fairness` | Every health state and precedence edge; progress through a job's life, reads during a chunk, `/items` paging; time-slice yield, T11 (round-robin across workspaces), pacing, T12 smoke (interactive p99 during a job) |
| `bench-dataset`, `bench-invariants`, `bench-harness` | Benchmark dataset determinism and guards; the invariant checker catches each corruption, and its CLI exits 1; harness helpers fail loudly and measure correctly |
| `stack/stack.stack.ts` | The running stack: migrated, healthy, 2 workers with 1 connection each, seed data served and isolated |

## Benchmarks

The benchmark runs a 50,000-deal move on a 517,500-row dataset (one 500k workspace and five
small ones), with interactive load, sweeps, and SIGKILL/SIGTERM recovery. It was run on one Apple
M3 Pro laptop, so the numbers are comparisons and correctness evidence, not production capacity.
Method, results and limitations: [BENCHMARKS.md](BENCHMARKS.md).

```sh
make bench-seed      # benchmark PostgreSQL (own volume, port 5434) and the 500k dataset
make bench-b2        # one scenario: b1 b2 b2-submit b3 b4 b5 b6 b7 b8 (REPS=3 by default)
make bench-all       # every scenario (about an hour with REPS=3)
make bench-report    # regenerate the result tables from benchmark/results/raw
make bench-verify    # invariant checks on the benchmark database; exits 1 on a violation
make bench-down      # stop the benchmark stack (bench-destroy also deletes its volume)
```

The benchmarks run as a separate compose project (`bsm-bench`), so they never touch the
development stack or its database.

## Layout

```
src/
  main.api.ts, main.worker.ts   process entry points
  config/  common/  database/   configuration, logger, signal handling, pools
  api/                          API module, health, error envelope, validation
  workspaces/                   X-Workspace-Id guard
  opportunities/  stages/       Part 1 endpoints and stage lookups
  bulk-moves/                   submission, progress with derived health, items
  worker/                       claim, chunk transaction, failure classification, retry policy,
                                lease-ending writes, job loop
  migrations/  seed/  cli/      migration runner, development seed, their commands
migrations/                     SQL migrations
test/                           Jest suites; test/stack runs against the compose stack
benchmark/                      benchmark dataset, scenarios, k6 script, invariant checker, results
```
