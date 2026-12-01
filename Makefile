.PHONY: help lint format test gcp-check up down disk-report

help:
	@echo "Available targets:"
	@echo "  make lint         - Run ruff linter (and sqlfluff when SQL models are added)"
	@echo "  make format       - Format Python code with ruff"
	@echo "  make test         - Run unit test suite with pytest"
	@echo "  make gcp-check    - Verify GCS + BigQuery connectivity and region match"
	@echo "  make up           - Build and start core Airflow + Postgres stack"
	@echo "  make down         - Stop core Airflow + Postgres stack"
	@echo "  make disk-report  - Report WSL2/C:/D: disk usage, Docker df, and container RAM"

lint:
	ruff check .

format:
	ruff format .

test:
	pytest -q

gcp-check:
	python -m scripts.check_gcp_connection

up:
	docker compose --profile core up -d --build

down:
	docker compose --profile core down

disk-report:
	bash scripts/disk_report.sh
