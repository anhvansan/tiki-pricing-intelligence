.PHONY: help lint format test

help:
	@echo "Available targets:"
	@echo "  make lint    - Run ruff linter (and sqlfluff when SQL models are added)"
	@echo "  make format  - Format Python code with ruff"
	@echo "  make test    - Run unit test suite with pytest"

lint:
	ruff check .

format:
	ruff format .

test:
	pytest -q
