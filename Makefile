.PHONY: setup infra migrate seed api relay worker monitor cleanup load test test-unit test-integration lint format typecheck check

setup:
	uv sync --locked

infra:
	docker compose up -d --wait
	docker/redpanda/create_topics.sh

migrate:
	uv run pgmigrate -d db -t latest migrate

seed:
	uv run python -m scripts.seed

api:
	uv run fastapi dev --host 0.0.0.0

relay:
	uv run python -m moderation.workers.outbox_relay

worker:
	uv run python -m moderation.workers.moderation_worker

monitor:
	uv run python -m moderation.jobs.moderation_monitor

cleanup:
	uv run python -m moderation.jobs.outbox_cleanup

load:
	docker compose run --rm k6 run -e RATE=$(or $(RATE),100) -e DURATION=$(or $(DURATION),2m) /scripts/k6.js

test:
	uv run pytest --cov-fail-under=100

test-unit:
	uv run pytest -m "not integration" --no-cov

test-integration:
	uv run pytest -m integration --no-cov

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff check --fix .
	uv run ruff format .

typecheck:
	uv run mypy

check: lint typecheck test
