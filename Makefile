# One-command developer workflow. Requires Docker (with Compose v2) and make; nothing else.
# Every recipe line stops make on a non-zero exit, so `make demo` fails if any step fails.

COMPOSE := docker compose
-include .env
API_HOST_PORT ?= 3000

.DEFAULT_GOAL := help
.PHONY: help env build up db migrate migrate-status seed test test-stack demo demo-clean \
        ps logs down reset check

help: ## List targets
	@grep -hE '^[a-z-]+:.*## ' Makefile | awk -F':.*## ' '{printf "  %-15s %s\n", $$1, $$2}'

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
