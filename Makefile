all: test

.PHONY: all install lint format test test-all brokers brokers-down build clean

install:
	uv sync --all-extras

lint:
	uv run ruff check oxalis tests
	uv run ruff format --check oxalis tests
	uv run mypy --ignore-missing-imports oxalis

format:
	-uv run ruff check --fix oxalis tests
	uv run ruff format oxalis tests

# needs the brokers, see tests/conftest.py for the urls
test: install lint
	uv run pytest --cov oxalis --cov-report term-missing tests/

test-all: install
	uv run --with nox --with nox-uv nox

brokers:
	docker compose -f docker-compose.test.yml up -d --wait redis rabbitmq kafka

brokers-down:
	docker compose -f docker-compose.test.yml down -v

build:
	rm -rf dist build
	uv build

clean:
	rm -rf .eggs *.egg-info dist build .pytest_cache .coverage .ruff_cache .mypy_cache .nox .venv
