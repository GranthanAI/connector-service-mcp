# Windows without make: run the commands by hand, e.g.  .venv\Scripts\python -m pytest tests\unit\test_settings.py -q
.PHONY: help setup infra-up infra-down db-create db-migrate topics dev worker test test-perf alerts-check lint fmt proto proto-check contracts docker-build docker-up docker-down clean

help:
	@echo "connector-service (port 8011)"
	@echo "  make setup                - copy .env.example to .env (if missing) and install dependencies with uv"
	@echo "  make infra-up             - start the shared dev infra (../docker-compose.yml)"
	@echo "  make infra-down           - stop the shared dev infra"
	@echo "  make db-create            - create connector_db in the shared Postgres (idempotent)"
	@echo "  make db-migrate           - apply Alembic migrations (0001-0003 so far)"
	@echo "  make topics               - create the Kafka topics this service produces (safe to run twice)"
	@echo "  make dev                  - run the API on 127.0.0.1:8011 with reload"
	@echo "  make worker               - run the worker (outbox relay, job runner, scheduler)"
	@echo "  make test FILE=tests/unit/test_settings.py - run ONE test file"
	@echo "  make lint                 - ruff, mypy --strict and import-linter"
	@echo "  make fmt                  - ruff format and autofix"
	@echo "  make proto                - generate src/connector/gen from proto/"
	@echo "  make proto-check          - diff proto/ against ../billing-service/proto (when that folder exists)"
	@echo "  make contracts            - write contracts/*.json"
	@echo "  make docker-build         - build the image"
	@echo "  make docker-up            - run connector-api and connector-worker on graphgpt-net"
	@echo "  make docker-down          - stop them"
	@echo "  make clean                - remove caches"

setup:
	@python -c "import os, shutil; os.path.exists('.env') or shutil.copy('.env.example', '.env')"
	uv sync

infra-up:
	docker compose -f ../docker-compose.yml up -d

infra-down:
	docker compose -f ../docker-compose.yml down

db-create:
	uv run python -m scripts.create_db

db-migrate:
	uv run alembic upgrade head

topics:
	uv run python -m scripts.create_topics

dev:
	uv run uvicorn connector.main_api:app --host 127.0.0.1 --port 8011 --reload --reload-dir src --proxy-headers --forwarded-allow-ips "$${FORWARDED_ALLOW_IPS:-127.0.0.1}"

worker:
	uv run python -m connector.main_worker

# Latency assertions (p95) run alone: they flake when other tests run at the same time.
test-perf:
	uv run python -m pytest tests/integration/test_tools_list.py -m perf -q -s

# Checks the Prometheus rules when promtool is installed.
alerts-check:
	@command -v promtool >/dev/null 2>&1 && promtool check rules deploy/prometheus/connector-alerts.yml || echo "promtool is not installed: rules not checked (docs/alerts.md describes each alert)"

# One file at a time; the full suite is run by the owner.
test:
	@test -n "$(FILE)" || (echo "usage: make test FILE=tests/unit/test_settings.py" && exit 1)
	uv run python -m pytest $(FILE) -q

lint:
	uv run ruff check src tests scripts migrations
	uv run mypy
	uv run lint-imports

fmt:
	uv run ruff format src tests scripts migrations
	uv run ruff check --fix src tests scripts migrations

proto:
	uv run python scripts/gen_proto.py

proto-check:
	uv run python scripts/proto_check.py

contracts:
	uv run python scripts/gen_contracts.py

docker-build:
	docker compose build

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down

clean:
	@python -c "import shutil, glob; [shutil.rmtree(p, ignore_errors=True) for p in glob.glob('**/__pycache__', recursive=True) + ['.pytest_cache', '.ruff_cache', '.mypy_cache']]"
