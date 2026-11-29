# Bulk Stage Move

An asynchronous bulk stage move for a CRM pipeline: one request moves up to 50,000 opportunities
to another stage in the background. Submission is idempotent, a worker crash loses nothing,
progress comes from committed state, a user's edit during the move wins over the move, and other
traffic keeps its share. Built with NestJS and PostgreSQL, which is the only coordinator (no
Redis, Kafka or scheduler).

| Document | Contents |
|---|---|
| This README | Running it, the API, commands, tests |
| [DESIGN.md](DESIGN.md) | Design decisions and trade-offs, failure handling, limitations, scaling |
| [BENCHMARKS.md](BENCHMARKS.md) | Dataset, method, measured results and their limits (one laptop) |

**Implemented:** the Part 1 API (create, move one with a transition, list a stage with keyset
pagination, all scoped by `X-Workspace-Id`); bulk moves filtered by stage, owner, status, value
and creation date; job progress with derived health; per-item outcomes. **Out of scope:** UI, real
authentication (the workspace header is trusted), cancellation, deletes, editing fields other
than stage, retention of job data, moves over 50,000, deployment and CI.

## Architecture

```
 client ──▶ API process (NestJS)
              interactive pool (5): create, move, list, progress, items
              submission pool  (2): POST /bulk-moves = one transaction: job row + all target items
                 │
                 ▼
            PostgreSQL 17: domain tables + bulk_jobs (queue, lease, counters) + bulk_job_items
                 ▲
                 │ claim (FOR UPDATE SKIP LOCKED), then one transaction per 500-item chunk
            worker processes (× 2, one connection each): poll, claim, move, pace, yield, retry
```

The API freezes the target set at submission; workers apply it in fenced chunk transactions whose
commits are the checkpoints. Why it is built this way, and what it does on every failure:
[DESIGN.md](DESIGN.md).

## Setup

**Prerequisites:** Docker with Compose v2 (Docker Desktop or OrbStack) and make. Only for host-side
checks and the benchmarks: Node.js 24 (`.nvmrc`) and `npm ci`. PostgreSQL 17 and the services run
in containers, on host ports 3000 (API) and 5433 (PostgreSQL), bound to `127.0.0.1`.

**One command,** from a clean clone:

```sh
git clone <repo-url> bulk-stage-move && cd bulk-stage-move
make demo
```

`make demo` stops at the first failing step. It creates `.env` from `.env.example` if missing,
builds the images, starts PostgreSQL, applies migrations, starts the API and 2 workers, seeds a
small dataset (idempotent), runs the unit and integration tests in a container against real
PostgreSQL, and finally runs the stack checks against the running services, including a bulk
move executed by a worker container. The services keep running on `http://localhost:3000`.

| To | Run |
|---|---|
| Stop the containers and keep the data | `make down` |
| Stop and delete the database volume | `make reset` |
| Run from an empty database | `make demo-clean` (`reset`, then `demo`) |

**Configuration.** `.env` (git-ignored) holds the local database credentials, the host ports
(`POSTGRES_HOST_PORT`, `API_HOST_PORT`), `WORKER_REPLICAS` and `LOG_LEVEL`. Every process
validates its environment at startup and lists every problem (`src/config/config.ts`).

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
| `WORKER_PACING_ROWS_PER_SEC` | 2000 | Row rate per job; a full chunk's pause must stay under half the lease |
| `SHUTDOWN_TIMEOUT_MS` | 10000 | Longest graceful shutdown before exit code 1 |

`docker-compose.yml` passes only the database URL, `LOG_LEVEL` and `SHUTDOWN_TIMEOUT_MS` to the
services, so in the compose stack the others take their defaults (the benchmark stack also passes
`WORKER_CHUNK_SIZE`, `WORKER_PACING_ROWS_PER_SEC` and `WORKER_TIME_SLICE_MS`). Fixed in code:
`lock_timeout` 2 s on both write paths, `statement_timeout` 10 s per chunk, the 50,000 cap,
`MAX_ATTEMPTS` 8, 2 in-process transaction retries, the 50-row floor for a halved chunk, and the
5-minute `stuck` threshold.

**Troubleshooting.**

- *Port already in use:* set `API_HOST_PORT` or `POSTGRES_HOST_PORT` in `.env`, then rerun.
- *Docker is not running:* the first compose step fails; start Docker Desktop or OrbStack.
- *A database from an older checkout:* the migration runner refuses an applied migration whose
  file changed (checksum). `make demo-clean` starts from an empty volume.
- *Which step failed:* `make demo` prints each command before it runs; `make logs` follows the
  services' JSON logs, and `make ps` shows their health.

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
what they returned. On a fresh `make demo-clean` the ids match (its stack checks already created
one deal and some jobs); timestamps differ, and every later `make demo` adds more rows. With the seed data, workspace 1 is "Acme Corp" (stages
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
{"id":34,"stage_id":1,"owner_id":101,"name":"New deal","value_cents":250000,"status":"open",
 "version":1,"created_at":"2026-11-29T15:33:53.915Z","updated_at":"2026-11-29T15:33:53.915Z"}
```

`201` returns the opportunity, with `version: 1`; no transition is written. Errors:
`400 validation_failed`, and `422 invalid_stage` when the stage is not in this workspace.

### `POST /opportunities/:id/move`: move one opportunity

Body: `{"to_stage_id": <id>}`.

```sh
curl -s -H 'X-Workspace-Id: 1' -H 'content-type: application/json' \
     -d '{"to_stage_id": 2}' localhost:3000/opportunities/34/move
```

```json
{"opportunity":{"id":34,"stage_id":2,"owner_id":101,"name":"New deal","value_cents":250000,
  "status":"open","version":2,"created_at":"2026-11-29T15:33:53.915Z","updated_at":"2026-11-29T15:33:53.934Z"},
 "transition":{"id":2,"opportunity_id":34,"from_stage_id":1,"to_stage_id":2,"source":"manual",
  "created_at":"2026-11-29T15:33:53.934Z"}}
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
{"job_id":4,"status":"queued","total_count":6,"created_at":"2026-11-29T15:33:53.957Z",
 "links":{"self":"/bulk-moves/4","items":"/bulk-moves/4/items"}}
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
curl -s -H 'X-Workspace-Id: 1' localhost:3000/bulk-moves/4
```

```json
{"job_id":4,"status":"completed","health":"completed","destination_stage_id":3,
 "total":6,"moved":6,"skipped":0,"failed":0,"pending":0,"percent_complete":100,"rate_per_sec":1200,
 "attempts":0,"created_at":"2026-11-29T15:33:53.957Z","started_at":"2026-11-29T15:33:54.794Z",
 "last_progress_at":"2026-11-29T15:33:54.799Z","lease_expires_at":null,"next_attempt_at":null,
 "finished_at":"2026-11-29T15:33:54.810Z","last_error":null,"blocked_by_job_id":null}
```

Every value comes from committed rows. A chunk in flight is invisible until it commits, and the
read never waits for it.

| Field | Meaning |
|---|---|
| `status` | `queued`, `running`, `completed` or `failed` |
| `pending` | `total − moved − skipped − failed` |
| `percent_complete` | `(moved + skipped + failed) / total`; 100 for a zero-target job |
| `rate_per_sec` | Processed items per second between `started_at` (first claim) and `last_progress_at`, so it includes time spent queued after yields or retries; `null` before any progress |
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
curl -s -H 'X-Workspace-Id: 1' 'localhost:3000/bulk-moves/4/items?limit=2'
```

```json
{"data":[{"seq":1,"opportunity_id":1,"status":"moved","reason":null,"processed_at":"2026-11-29T15:33:54.799Z"},
         {"seq":2,"opportunity_id":7,"status":"moved","reason":null,"processed_at":"2026-11-29T15:33:54.799Z"}],
 "next_cursor":2}
```

Items come back in `seq` order, a keyset walk of the `(job_id, seq)` primary key. `reason` is:

- `modified_since_snapshot` or `not_found` for skipped items.
- The SQLSTATE for failed items.
- `null` otherwise.

Errors: `404 job_not_found` and `400 validation_failed`.

## Commands

`make help` lists every target. **Host** marks targets that need Node 24 and `npm ci` on the
host; the rest need only Docker and make.

| Target | Host | What it does |
|---|---|---|
| `make demo` / `make demo-clean` | | Everything, as in Setup / the same from an empty database |
| `make env` | | Create `.env` from `.env.example` if missing (every compose target does this) |
| `make build` | | Build the runtime and dev images |
| `make up` | | Start PostgreSQL, migrate, start the API and workers |
| `make db` | | Start PostgreSQL only |
| `make migrate` / `make migrate-status` | | Apply pending migrations / list applied and pending ones |
| `make seed` | | Load the development dataset: 2 workspaces, 10 stages, 32 opportunities (idempotent) |
| `make test` | | Unit and integration tests in a container |
| `make test-stack` | | Checks against the running stack (after `make up`) |
| `make ps` / `make logs` | | Service status / follow the JSON logs |
| `make down` / `make reset` | | Stop (keep the data) / stop and delete the database volume |
| `make check` | ✓ | Type-check and lint |
| `make bench-*` | ✓ | Benchmarks: seed, run, report, verify, reset, stop ([BENCHMARKS.md](BENCHMARKS.md#reproduce)) |

Migrations are forward-only SQL files in `migrations/`, applied each in its own transaction under
an advisory lock; an applied file that was edited, is missing, or is out of order is rejected.

## Tests

```sh
make test                                   # in the dev container, against real PostgreSQL
make db && DATABASE_URL=postgres://bsm:bsm_local_dev_only@localhost:5433/bulk_stage_move npm test   # on the host
npm run typecheck && npm run lint           # or: make check
```

Each integration file creates and drops its own scratch database (`bsm_test_*`), so files run in
parallel and never touch the development data. The process tests run the compiled entry points
as real child processes, which is why `npm test` builds first. `test/stack/` runs against the
compose stack. Test names refer to these scenarios:

| Test | Scenario |
|---|---|
| T1 | 10 concurrent identical submissions with one key create exactly one job, with items present at the first response |
| T2 | The same key with a different request is `422`, and the original job is unchanged |
| T3 | A worker paused past its lease and replaced by another writes nothing (fencing) |
| T4 | 20 concurrent claimers: one running job per workspace, one token per claimed job |
| T5 | A backend killed just before a chunk's COMMIT leaves no trace of that chunk |
| T6 | A real worker process SIGKILLed mid-job; a new worker completes it with `attempts = 1` and no duplicate |
| T7 | Deals moved, renamed or deleted after the snapshot, or locked by a user, are skipped and keep their state |
| T8 | A chunk applied twice, or a pre-existing transition: still exactly one transition per moved deal |
| T9 | After every chunk and every failure the invariant query holds; completed-with-pending is rejected |
| T10 | Cross-workspace stages, jobs and transitions are rejected (422, 404, FK) and other workspaces stay byte-identical |
| T11 | 2 workers, 4 jobs in workspace A, then 1 in B: B is not starved, never 2 running in a workspace |
| T12 | Smoke check: interactive latency stays low during a bulk job with the submission pool saturated |

## Benchmarks

A 50,000-deal move on a 517,500-row dataset (one 500k workspace and five small ones), with
interactive load, paced and unpaced runs, sweeps, and SIGKILL/SIGTERM recovery. It was run on one
Apple M3 Pro laptop, so the numbers are comparisons and correctness evidence, not production
capacity. Method, results and limitations: [BENCHMARKS.md](BENCHMARKS.md).

```sh
make bench-seed      # benchmark PostgreSQL (own volume, port 5434) and the 500k dataset
make bench-b3        # one scenario (see BENCHMARKS.md for the list); REPS=3 by default
make bench-all       # every scenario
make bench-report    # regenerate the result tables from benchmark/results/raw
```

## Layout

```
src/main.api.ts, src/main.worker.ts   process entry points
src/opportunities/, src/stages/       Part 1 endpoints
src/bulk-moves/                       submission, progress with derived health, items
src/worker/                           claim, chunk transaction, failure classification, retries, job loop
src/config/, common/, database/, api/, workspaces/, migrations/, seed/, cli/   infrastructure
migrations/                           SQL schema
test/                                 Jest suites; test/stack/ runs against the compose stack
benchmark/                            dataset, scenarios, k6 script, invariant checker, results
```
