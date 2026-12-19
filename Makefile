.PHONY: setup dev test lint format typecheck check

setup:
	uv sync --locked

dev:
	uv run fastapi dev --host 0.0.0.0

test:
	uv run pytest --cov-fail-under=100

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff check --fix .
	uv run ruff format .

typecheck:
	uv run mypy

check: lint typecheck test
