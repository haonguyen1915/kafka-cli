.PHONY: install dev lint format test build clean publish

install:
	poetry install --no-dev

dev:
	poetry install

lint:
	poetry run ruff check src/ tests/
	poetry run ruff format --check src/ tests/
	poetry run mypy src/

format:
	poetry run ruff check --fix src/ tests/
	poetry run ruff format src/ tests/

test:
	poetry run pytest

test-cov:
	poetry run pytest --cov=kafka_cli --cov-report=html --cov-report=term

build: clean
	poetry build

clean:
	rm -rf dist/ build/ *.egg-info src/*.egg-info
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true

publish: build
	poetry publish

publish-test: build
	poetry publish -r testpypi
