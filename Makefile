.PHONY: help lint format test gcp-check up down ui ui-down disk-report

help:
	@echo "Available targets:"
	@echo "  make lint         - Run ruff linter (and sqlfluff when SQL models are added)"
	@echo "  make format       - Format Python code with ruff"
	@echo "  make test         - Run unit test suite with pytest"
	@echo "  make gcp-check    - Verify GCS + BigQuery connectivity and region match"
	@echo "  make up           - Build and start core Airflow + Postgres stack"
	@echo "  make down         - Stop core Airflow + Postgres stack"
	@echo "  make ui           - Build and start Streamlit dashboard (--profile ui)"
	@echo "  make ui-down      - Stop Streamlit dashboard (--profile ui)"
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

ui:
	docker compose --profile ui up -d --build

ui-down:
	docker compose --profile ui down

disk-report:
	bash scripts/disk_report.sh
