# Bulk Stage Move

An asynchronous, idempotent and resumable bulk stage move for up to 50,000 opportunities,
built on NestJS and PostgreSQL. PostgreSQL is the only coordinator: it holds the data, the job
queue, the checkpoints and the progress. There is no Redis, Kafka or scheduler.

> **Status: milestone M1 (schema and constraints).** The two processes, the database, the
> migration runner, the seed pipeline, the test harness and the full domain schema with its
> constraints are in place. The endpoints (M2–M3) and worker execution (M4 onward) are not
> implemented yet.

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
| `src/main.api.ts` | HTTP API. In M0 it serves `GET /health` and `GET /health/ready`. Its pool has 5 connections. |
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
| `seed.spec.ts` | Refuses while migrations are pending, idempotent, atomic, CLI exit codes |
| `schema.spec.ts` | Every domain constraint, asserted by SQLSTATE and constraint name: tenant FKs, lease, progress, items, transitions. Also the architecture's write sequence is admitted, and the catalog (tables, indexes, FKs, CHECKs) is exact |
| `stack/stack.stack.ts` | The running stack: migrated, API healthy over the network, 2 workers each holding 1 connection |

## Layout

```
src/
  main.api.ts, main.worker.ts   process entry points
  config/                       configuration loading and validation
  common/                       logger, lifecycle (signals), boot, CoreModule (config/logger/pool)
  database/                     pool and client factories
  api/                          API module and health controller
  worker/                       worker module (idle in M0)
  migrations/                   migration runner
  seed/                         seed steps and runner
  cli/                          migrate and seed commands
migrations/                     NNNN_name.sql files (0001: domain schema)
test/                           Jest suites; test/stack runs against the compose stack
```
