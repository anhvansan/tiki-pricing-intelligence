.PHONY: help lint format test gcp-check

help:
	@echo "Available targets:"
	@echo "  make lint       - Run ruff linter (and sqlfluff when SQL models are added)"
	@echo "  make format     - Format Python code with ruff"
	@echo "  make test       - Run unit test suite with pytest"
	@echo "  make gcp-check  - Verify GCS + BigQuery connectivity and region match"

lint:
	ruff check .

format:
	ruff format .

test:
	pytest -q

gcp-check:
	python -m scripts.check_gcp_connection
