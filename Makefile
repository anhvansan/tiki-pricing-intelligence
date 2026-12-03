CATEGORY ?= 1789
SLOT ?= daily
DATE ?=

.PHONY: help lint format test secret-scan gcp-check bq-bench \
	up down ui ui-down ui-local \
	crawl validate-parquet load \
	dbt-build dbt-test alert-test disk-report

help:
	@echo "Tiki Price & Promotion Intelligence — Available targets:"
	@echo "  make lint              - Run ruff linter (and sqlfluff if installed)"
	@echo "  make format            - Format Python code with ruff"
	@echo "  make test              - Run unit test suite with pytest"
	@echo "  make secret-scan       - Scan git-tracked files for secrets (R6)"
	@echo "  make gcp-check         - Verify GCS + BigQuery connectivity & region match"
	@echo "  make bq-bench          - Benchmark BigQuery partition & cluster byte savings"
	@echo "  make up                - Build and start core Airflow + Postgres stack"
	@echo "  make down              - Stop core Airflow + Postgres stack"
	@echo "  make ui                - Build and start Streamlit dashboard (--profile ui)"
	@echo "  make ui-down           - Stop Streamlit dashboard (--profile ui)"
	@echo "  make ui-local          - Run Streamlit dashboard directly on local Python"
	@echo "  make crawl             - Run crawler (CATEGORY=$(CATEGORY) SLOT=$(SLOT))"
	@echo "  make validate-parquet  - Validate raw JSONL -> Parquet & upload GCS"
	@echo "  make load              - Load processed Parquet from GCS into BigQuery"
	@echo "  make dbt-build         - Run dbt snapshot + dbt build inside airflow-scheduler"
	@echo "  make dbt-test          - Run dbt test inside airflow-scheduler"
	@echo "  make alert-test        - Send dry-run Discord alert verification message"
	@echo "  make disk-report       - Report WSL2/C:/D: disk usage, Docker df, and RAM"

lint:
	ruff check .
	@python -c "import importlib.util, subprocess, sys; sys.exit(subprocess.call(['sqlfluff', 'parse', 'dbt_tiki/models/']) if importlib.util.find_spec('sqlfluff') else 0)"

format:
	ruff format .

test:
	pytest -q

secret-scan:
	python scripts/check_secrets.py

gcp-check:
	python -m scripts.check_gcp_connection

bq-bench:
	python -m scripts.bq_cost_benchmark

up:
	docker compose --profile core up -d --build

down:
	docker compose --profile core down

ui:
	docker compose --profile ui up -d --build

ui-down:
	docker compose --profile ui down

ui-local:
	streamlit run src/dashboard/app.py

crawl:
	python -m src.crawler.run --category $(CATEGORY) --slot $(SLOT)

validate-parquet:
	python -m src.loader.gcs_uploader --category $(CATEGORY) --slot $(SLOT) $(if $(DATE),--date $(DATE),)

load:
	python -m src.loader.bq_loader --category $(CATEGORY) --slot $(SLOT) $(if $(DATE),--date $(DATE),)

dbt-build:
	docker compose exec airflow-scheduler /opt/dbt_venv/bin/dbt snapshot --project-dir /opt/airflow/dbt_tiki --profiles-dir /opt/airflow/dbt_tiki
	docker compose exec airflow-scheduler /opt/dbt_venv/bin/dbt build --project-dir /opt/airflow/dbt_tiki --profiles-dir /opt/airflow/dbt_tiki

dbt-test:
	docker compose exec airflow-scheduler /opt/dbt_venv/bin/dbt test --project-dir /opt/airflow/dbt_tiki --profiles-dir /opt/airflow/dbt_tiki

alert-test:
	python -m src.alerting.discord --test-message --dry-run

disk-report:
	bash scripts/disk_report.sh
