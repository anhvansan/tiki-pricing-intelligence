# Code Map — Bản đồ khái niệm & Mã nguồn

> Bảng đối chiếu giữa khái niệm DE/AE (Fxx/Txx) và vị trí triển khai thực tế trong repository.

| Khái niệm | Module | File:dòng | Symbol | Cập nhật ở task |
| ----- | ----- | ----- | ----- | ----- |
| Environment Settings & Secret Masking | T08 / R6 | `src/common/config.py:17` | `Settings` | 1.1 |
| Cached Settings Provider | T08 | `src/common/config.py:50` | `get_settings` | 1.1 |
| YAML Config Loader | T08 | `src/common/config.py:55` | `load_yaml_config` | 1.1 |
| Lint, Test & SQLFluff Config | T08 | `pyproject.toml:1` | `tool.ruff / tool.pytest / tool.sqlfluff` | 1.1 |
| Git Secrets & Fixture Whitelist | T08 / R6 | `.gitignore:1` | `.env / secrets/ / *.json` | 1.1 |
| Shell Script LF Line Ending | T07 | `.gitattributes:1` | `*.sh text eol=lf` | 1.1 |
| GCS & BigQuery Region Alignment | F04 / T03 | `scripts/check_gcp_connection.py:26` | `regions_match` | 1.2 |
| GCP Connectivity & Dataset Check | T03 | `scripts/check_gcp_connection.py:39` | `run_gcp_check` | 1.2 |
| Isolated `/opt/dbt_venv` & Pinned Airflow Image | T05 / R4 | `infra/airflow/Dockerfile:1` | `tiki-airflow:2.10.4` | 1.3 |
| LocalExecutor Stack, Memory Limits & Named Volume | T05 / T07 | `docker-compose.yml:1` | `postgres_data / airflow-scheduler` | 1.3 |
| WSL2 Disk & Resource Baseline Report | T07 / R5 | `scripts/disk_report.sh:1` | `make disk-report` | 1.4 |
| Tiki Public Listing API Probe | F03 / F09 / R1 | `scripts/explore_api.py:1` | `probe_all` | 2.1 |
| Target Categories & Crawl Limits Config | R1 / ADR-004 | `config/categories.yaml:1` | `categories` | 2.1 |
| Price & Promo SHA-256 Hashing | F03 / R12 | `src/common/hashing.py:8` | `compute_price_promo_hash` | 2.2 |
| Data Contract & DLQ Validation | F03 / T02 | `src/crawler/validator.py:209` | `validate_listings` | 2.2 |
| Schema Drift Detector | F03 / T02 | `src/crawler/drift.py:90` | `detect_schema_drift` | 2.2 |
| Deduplication & Coverage Calculation | F02 / R11 | `src/crawler/parser.py:61` | `deduplicate_items / compute_coverage` | 2.3 |
| Idempotent Raw JSONL.gz Partition Writer | F01 / R9 | `src/crawler/parser.py:98` | `write_jsonl_gz` | 2.3 |
| Rate Limit, Retry & Circuit Breaker | F02 / T01 | `src/crawler/client.py:207` | `TikiAsyncClient.fetch_page` | 2.3 |
| Async Crawl CLI Runner | F01 / F02 | `src/crawler/run.py:40` | `run_crawl` | 2.3 |
| Strict PyArrow Parquet Schema (`v1`) | F03 / F04 / T02 | `src/loader/parquet_writer.py:18` | `TIKI_LISTING_V1_ARROW_SCHEMA` | 3.1 |
| Validate, Dedup, DLQ & Parquet Partition Processor | F01 / F03 / T02 | `src/loader/parquet_writer.py:165` | `process_raw_partition` | 3.1 |
| Idempotent Multi-Layer GCS Uploader | F01 / F04 / T03 | `src/loader/gcs_uploader.py:37` | `GCSUploader / process_and_upload_partition` | 3.1 |
| Transactional Stage-and-Swap SQL | F01 / T03 | `src/loader/bq_loader.py:139` | `build_stage_swap_sql` | 3.2 |
| BigQuery Batch Parquet & Ops Loader | F01 / F04 / T03 | `src/loader/bq_loader.py:242` | `BigQueryLoader` | 3.2 |
| BigQuery Partition & Cluster Cost Benchmark | F04 / T03 | `scripts/bq_cost_benchmark.py:130` | `run_benchmark` | 3.3 |
| Reusable Airflow Ingest Task Callables | F01 / R8 / R9 | `src/loader/ingest_tasks.py:25` | `resolve_hot_run_slot / task_crawl_category / task_validate_and_upload_gcs / task_load_bigquery` | 5.1a |
| Hot Categories Ingest DAG (4x/day VN) | T05 / R8 | `dags/tiki_ingest_hot_dag.py:45` | `tiki_ingest_hot` | 5.1a |
| Standard Categories Daily Ingest DAG | T05 / R8 | `dags/tiki_ingest_daily_dag.py:45` | `tiki_ingest_daily` | 5.1a |
| dbt BigQuery Profile & Env Config | T04 / R6 | `dbt_tiki/profiles.yml:1` | `tiki_bigquery` | 4.1 |
| Custom BigQuery Schema Naming Macro | T04 | `dbt_tiki/macros/generate_schema_name.sql:1` | `generate_schema_name` | 4.1 |
| Staging Listings View (ADR-004) | F05 / T04 / ADR-004 | `dbt_tiki/models/staging/stg_listings.sql:1` | `stg_listings` | 4.1 |
| Staging Crawl Telemetry View | F05 / T04 | `dbt_tiki/models/staging/stg_crawl_runs.sql:1` | `stg_crawl_runs` | 4.1 |
| Product SCD Type 2 Snapshot (`DROPPED_OUT_OF_TOP_N`) | F05 / T04 / ADR-004 | `dbt_tiki/snapshots/snp_product.sql:1` | `snp_product` | 4.1 |
| Seller SCD Type 2 Snapshot (`seller_group`) | F05 / T04 / ADR-004 | `dbt_tiki/snapshots/snp_seller.sql:1` | `snp_seller` | 4.1 |
| Daily Product Metrics (RANGE 30d + Self-Join Median) | F06 / T04 / R10 | `dbt_tiki/models/intermediate/int_daily_product_metrics.sql:1` | `int_daily_product_metrics` | 4.2 |
| Price Change Events (`LAG(price)`) | F06 / T04 | `dbt_tiki/models/intermediate/int_price_change_events.sql:1` | `int_price_change_events` | 4.2 |
| Promotion Periods (Gaps & Islands + Fatigue Slope) | F06 / T04 | `dbt_tiki/models/intermediate/int_promo_periods.sql:1` | `int_promo_periods` | 4.2 |
| Product SCD2 Dimension (`DROPPED_OUT_OF_TOP_N`) | F05 / ADR-004 | `dbt_tiki/models/marts/dim_product.sql:1` | `dim_product` | 4.3a |
| Seller SCD2 Dimension (`seller_group`) | F05 / ADR-004 | `dbt_tiki/models/marts/dim_seller.sql:1` | `dim_seller` | 4.3a |
| Daily Product Fact Table (Z-score Anomaly) | F06 / R7 | `dbt_tiki/models/marts/fct_product_daily.sql:1` | `fct_product_daily` | 4.3a |
| Fake Promo Detection Mart (`is_fake_promo`) | F06 / R10 | `dbt_tiki/models/marts/mart_promo_quality.sql:1` | `mart_promo_quality` | 4.3a |
| Crawl Health & SLO Summary Mart | F02 / R14 | `dbt_tiki/models/marts/mart_crawl_health.sql:1` | `mart_crawl_health` | 4.3a |
| Price & Discount Bounds Singular Test | F09 / T04 | `dbt_tiki/tests/assert_fct_product_daily_price_and_discount_bounds.sql:1` | `assert_fct_product_daily_price_and_discount_bounds` | 4.4 |
| Staging-to-Fact SKU Count Reconciliation Test | F09 / R13 | `dbt_tiki/tests/assert_reconcile_fct_vs_stg_product_counts.sql:1` | `assert_reconcile_fct_vs_stg_product_counts` | 4.4 |
| SCD2 Single Current Row Singular Test | F05 / F09 | `dbt_tiki/tests/assert_scd2_single_current_row.sql:1` | `assert_scd2_single_current_row` | 4.4 |
| Fake Promo Insufficient History Guard Test | F09 / R10 | `dbt_tiki/tests/assert_fake_promo_null_when_insufficient_history.sql:1` | `assert_fake_promo_null_when_insufficient_history` | 4.4 |
| Daily dbt Transform DAG (`/opt/dbt_venv`) | T04 / T05 | `dags/tiki_transform_dag.py:23` | `tiki_transform_daily` | 5.1b |
| Alert Thresholds & Cooldown Config | R6 / ADR-008 | `config/alerts.yaml:1` | `thresholds / anti_spam` | 5.2 |
| Alert Rules & Colored Discord Embeds | F06 / ADR-008 | `src/alerting/rules.py:26` | `evaluate_crawl_health / evaluate_pricing_anomalies / evaluate_fake_promos / format_discord_embed` | 5.2 |
| Anti-Spam Alert State Store (JSON) | F01 / ADR-008 | `src/alerting/state.py:12` | `AlertStateStore` | 5.2 |
| Discord Webhook Client & BQ Runner | R6 / ADR-008 | `src/alerting/discord.py:34` | `DiscordWebhookClient / dispatch_alerts / run_alerts` | 5.2 |
| FinOps BigQuery Query Layer & Cache | F08 / T06 / R7 | `src/dashboard/queries.py:238` | `execute_bq_query / load_overview_products / compute_promo_kpis` | 6.1 |
| Dashboard Semantic Theme & R10 Formatters | T06 / R10 | `src/dashboard/theme.py:12` | `SELLER_GROUP_COLORS / format_vnd / slo_badge / style_altair_chart` | 6.1 |
| Multipage App & FinOps Sidebar Telemetry | T06 / F08 | `src/dashboard/app.py:120` | `main / _build_sidebar_filters / _render_finops_sidebar` | 6.1 |
| Overview Page (SKU, Seller Group, Price Events) | T06 | `src/dashboard/pages/overview.py:33` | `render_overview_page` | 6.1 |
| Promo Quality Page (14d History Guard & Deep Sale) | T06 / R10 | `src/dashboard/pages/promo_quality.py:31` | `render_promo_quality_page` | 6.1 |
| Crawl Health & Ops Page (SLO & Heatmap) | T06 / F10 | `src/dashboard/pages/crawl_health.py:30` | `render_crawl_health_page` | 6.1 |
| Pinned Streamlit UI Image (`--profile ui`) | T06 / R4 / R5 | `infra/streamlit/Dockerfile:1` | `tiki-streamlit:1.44.1` | 6.1 |
| Secret Guard Scanner (R6) | T08 / R6 | `scripts/check_secrets.py:44` | `scan_file_paths / scan_text / run_secret_scan` | 7.2 |
| GitHub Actions Offline CI Workflow | T08 / R11 | `.github/workflows/ci.yml:1` | `secret-scan / python-lint-and-test / dbt-and-sql-lint` | 7.2 |
| Standardized Operational Makefile | T08 | `Makefile:1` | `lint / test / secret-scan / up / ui / crawl / dbt-build` | 7.1 |
| Phase 1 Verified Benchmarks & SLOs Report | R14 / F08 | `docs/benchmarks/results.md:1` | `SLO Actuals & BQ Benchmark` | 7.3 |
| Portfolio README (DE + AE Architecture & Gallery) | R14 / T08 | `README.md:1` | `End-to-End Architecture & Quickstart` | 7.4 |
