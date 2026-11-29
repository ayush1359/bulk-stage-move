# One-command developer workflow. Requires Docker (with Compose v2) and make; nothing else.
# Every recipe line stops make on a non-zero exit, so `make demo` fails if any step fails.

COMPOSE := docker compose
-include .env
API_HOST_PORT ?= 3000

.DEFAULT_GOAL := help
.PHONY: help env build up db migrate migrate-status seed test test-stack demo demo-clean \
        ps logs down reset check bench-tools bench-db bench-seed bench-reset-dataset bench-reset \
        bench-verify bench-all bench-report bench-down bench-destroy

help: ## List targets
	@grep -hE '^[a-z0-9%-]+:.*## ' Makefile | awk -F':.*## ' '{printf "  %-20s %s\n", $$1, $$2}'

env: ## Create .env from .env.example if missing
	@test -f .env || { cp .env.example .env && echo "created .env from .env.example"; }

build: env ## Build the runtime and dev images
	$(COMPOSE) build
	$(COMPOSE) --profile tools build test

db: env ## Start PostgreSQL and wait until it is healthy
	$(COMPOSE) up -d --wait db

migrate: db ## Apply pending migrations
	$(COMPOSE) run --rm migrate

migrate-status: db ## Show applied and pending migrations
	$(COMPOSE) run --rm migrate node dist/cli/migrate.js status

up: migrate ## Start the API and worker replicas and wait until healthy
	$(COMPOSE) up -d --wait api worker

seed: db ## Seed the small development dataset (idempotent)
	$(COMPOSE) run --rm seed

test: db ## Unit + integration tests (real PostgreSQL, scratch databases)
	$(COMPOSE) run --rm test npm test

test-stack: env ## Checks against the running stack (requires `make up`)
	$(COMPOSE) run --rm test npm run test:stack

demo: build up seed ## Build, start db, migrate, start api + workers, seed, run all tests
	$(COMPOSE) run --rm test
	@echo
	@echo "demo OK: API at http://localhost:$(API_HOST_PORT)/health; workers running."
	@echo "Services keep running. Stop with 'make down'; wipe the database with 'make reset'."

demo-clean: reset demo ## Same as demo, starting from an empty database volume

ps: env ## Show service status
	$(COMPOSE) ps

logs: env ## Follow logs of all services
	$(COMPOSE) logs -f --tail=100

down: env ## Stop and remove containers (keeps the database volume)
	$(COMPOSE) --profile tools down --remove-orphans

reset: env ## Stop everything and delete the database volume
	$(COMPOSE) --profile tools down --volumes --remove-orphans

check: ## Type-check and lint on the host (needs Node 24 and `npm ci`)
	npm run typecheck
	npm run lint

# --- Benchmarks (see BENCHMARKS.md) --------------------------------------------------------------
# A separate compose project (own PostgreSQL volume, ports 5434/3001), so benchmarks never touch
# the development database. The harness runs on the host (Node 24, `npm ci`) because it drives
# docker (scaling, SIGKILL/SIGTERM of workers) and runs k6 in a container on the bench network.
BENCH := POSTGRES_DB=bsm_bench POSTGRES_HOST_PORT=5434 API_HOST_PORT=3001 \
         $(COMPOSE) -p bsm-bench -f docker-compose.yml -f benchmark/compose.bench.yml
REPS ?= 3

bench-tools: env ## Build the app image and the benchmark tooling (dist-bench/)
	$(COMPOSE) build migrate
	npm run build:bench

bench-db: bench-tools ## Start the benchmark PostgreSQL
	$(BENCH) up -d --wait db

bench-seed: bench-db ## Create and verify the 500k benchmark dataset (kept if it already exists)
	node dist-bench/benchmark/seed.js

bench-reset-dataset: bench-db ## Drop and rebuild the benchmark dataset from its seed
	node dist-bench/benchmark/seed.js --reset

bench-reset: bench-db ## Recreate bsm_bench from the template (discard a run's changes)
	node dist-bench/benchmark/reset.js

bench-verify: bench-db ## Invariant checks on bsm_bench; exits 1 on any violation
	node dist-bench/benchmark/invariants.js

bench-b%: bench-seed ## One scenario, e.g. make bench-b3 REPS=3 (b1 b2 b2-submit b2-unpaced b3 b3-unpaced … b8)
	node dist-bench/benchmark/run.js b$* --reps $(REPS)

bench-all: bench-seed ## Every scenario, REPS repetitions each (roughly 70 minutes with REPS=3)
	node dist-bench/benchmark/run.js all --reps $(REPS)

bench-report: ## Tables (median [min-max]) from benchmark/results/raw -> results/summary.md
	npm run build:bench
	node dist-bench/benchmark/report.js

bench-down: ## Stop the benchmark stack (keeps the benchmark volume)
	$(BENCH) down --remove-orphans

bench-destroy: ## Stop the benchmark stack and delete its volume (the dataset)
	$(BENCH) down --volumes --remove-orphans
