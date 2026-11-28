# Bulk Stage Move

An asynchronous, idempotent and resumable bulk stage move for up to 50,000 opportunities,
built on NestJS and PostgreSQL. PostgreSQL is the only coordinator: it holds the data, the job
queue, the checkpoints and the progress. There is no Redis, Kafka or scheduler.

> **Status: milestone M2 (Part 1 endpoints).** The two processes, the database, the migration
> runner, the full domain schema with its constraints, a development seed and the Part 1 API
> (create, move one, list a stage) are in place. Bulk submission (M3) and worker execution
> (M4 onward) are not implemented yet.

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
| `src/main.worker.ts` | Background worker, with no HTTP server. Each replica holds one connection. In M0 it connects, reports ready and idles until it is signalled; the claim loop arrives in M4. |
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
| `processes.spec.ts` | Real processes: SIGTERM/SIGINT gives exit 0, a signal during boot is handled, bad config or no database gives exit 1 |
| `migrations.spec.ts` | Clean-database apply, idempotent re-run, rollback of a failed migration, checksum and ordering guards, concurrent runners, CLI exit codes |
| `seed.spec.ts` | Development dataset: exact counts, re-run inserts nothing, the same ids on any clean database, no cross-workspace rows; refuses while migrations are pending, atomic, CLI exit codes |
| `workspace-scope.spec.ts` | The `X-Workspace-Id` guard on all three endpoints (400/404 cases), cross-workspace isolation (404, never 403; nothing written), the error envelope (unknown route, malformed JSON or URL, 413) |
| `opportunities-create.spec.ts` | Create: 201 shape, defaults, every validation rule and boundary, `422 invalid_stage` (missing or foreign stage), row stored in the header workspace with no transition |
| `opportunities-move.spec.ts` | Move: stage, version + 1 and exactly one `manual` transition; same-stage no-op; 404/422/400 cases; rollback when the transition insert fails; `503 busy_retry` after `lock_timeout`; concurrent moves serialized |
| `stage-listing.spec.ts` | Listing: ascending ids, default and bounded `limit`, cursor walk across pages with no duplicates or gaps, empty stage, isolation, 404/400 cases, index range scan with no sort |
| `schema.spec.ts` | Every domain constraint, asserted by SQLSTATE and constraint name: tenant FKs, lease, progress, items, transitions. Also the architecture's write sequence is admitted, and the catalog (tables, indexes, FKs, CHECKs) is exact |
| `stack/stack.stack.ts` | The running stack: migrated, API healthy over the network, 2 workers each holding 1 connection, seeded workspaces served and isolated (read-only) |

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
  worker/                       worker module (idle in M0)
  migrations/                   migration runner
  seed/                         seed steps and runner
  cli/                          migrate and seed commands
migrations/                     NNNN_name.sql files (0001: domain schema)
test/                           Jest suites; test/stack runs against the compose stack
```
