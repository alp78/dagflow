ifneq (,$(wildcard .env))
include .env
export
endif

COMPOSE ?= docker compose
CONTROL_DSN ?= postgresql://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:$(POSTGRES_PORT)/dagflow_control
WORKFLOW_DSNS = $(shell UV_PROJECT_ENVIRONMENT=.dagflow uv run python -c "import json; c=json.load(open('config.json')); print(' '.join(w.get('db_name', 'dagflow_'+w['name']) for w in c['workflows']))")

UV := UV_PROJECT_ENVIRONMENT=.dagflow uv
WORKFLOW_SRC = $(shell UV_PROJECT_ENVIRONMENT=.dagflow uv run python -c "import json; c=json.load(open('config.json')); print(' '.join(w['path']+'/src' for w in c['workflows']))")

.PHONY: up down logs ps db-init db-migrate-control db-migrate-workflow seed warehouse-init test lint typecheck format py-sync ui-install sync-config ui-rebuild

up:
	BUILD_HASH=$$(date +%s) $(COMPOSE) up --build -d

ui-rebuild:
	BUILD_HASH=$$(date +%s) $(COMPOSE) up -d --build ui

down:
	$(COMPOSE) down --remove-orphans

logs:
	$(COMPOSE) logs -f --tail=200

ps:
	$(COMPOSE) ps

db-init: db-migrate-control db-migrate-workflow seed warehouse-init

db-migrate-control:
	$(UV) run python ops/scripts/manage_db.py migrate --dsn "$(CONTROL_DSN)" --target control

db-migrate-workflow:
	@for db in $(WORKFLOW_DSNS); do \
		echo "Migrating workflow database: $$db"; \
		$(UV) run python ops/scripts/manage_db.py migrate --dsn "postgresql://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:$(POSTGRES_PORT)/$$db" --target workflow; \
	done

seed:
	$(UV) run python ops/scripts/manage_db.py seed --dsn "$(CONTROL_DSN)" --target control

warehouse-init:
	$(UV) run python ops/scripts/init_warehouse.py

py-sync:
	$(UV) sync --all-packages --dev

ui-install:
	pnpm install

lint:
	$(UV) run ruff check .
	$(UV) run mypy apps/api/src apps/dagster/src packages/pipeline-framework/src packages/source-adapters/src $(WORKFLOW_SRC)
	pnpm lint

typecheck:
	$(UV) run mypy apps/api/src apps/dagster/src packages/pipeline-framework/src packages/source-adapters/src $(WORKFLOW_SRC)
	pnpm typecheck

test:
	$(UV) run pytest
	pnpm test

format:
	$(UV) run ruff format .
	pnpm format

sync-config:
	$(UV) run python ops/scripts/sync_config.py
