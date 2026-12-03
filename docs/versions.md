# Phiên bản Công cụ & Thư viện (R4 — Pin Versions)

> Quy tắc R4: Không dùng tag `latest` trong Dockerfile/`docker-compose.yml`. Mọi phiên bản đang dùng trong dự án phải được ghi nhận tại đây.

| Thành phần | Phiên bản hiện tại | Vai trò | Chốt ở Task |
| ----- | ----- | ----- | ----- |
| Python | `3.13.11` (yêu cầu `>=3.11`) | Runtime chính cho crawler, loader, dashboard | 1.1 |
| `pydantic` | `2.12.4` | Validate Data Contract `tiki_listing.v1` | 1.1 |
| `pydantic-settings` | `2.12.0` | Đọc biến môi trường & `.env` an toàn | 1.1 |
| `PyYAML` | `6.0.3` | Đọc file cấu hình `config/*.yaml` | 1.1 |
| `pytest` | `9.1.1` | Chạy unit & integration test | 1.1 |
| `ruff` | `0.17.5` | Lint & format code Python | 1.1 |
| `pyarrow` | `25.0.1` | Xuất Parquet chuẩn schema (`snappy`) | 1.1 (local) / 3.1 |
| `scikit-learn` | `1.9.0` | Phân cụm chiến lược giá (P4) | 1.1 (local) |
| `streamlit` | `1.67.0` (local) / `1.44.1` (Docker `python:3.11.11-slim`) | Dashboard Serving Layer (`--profile ui`) | 1.1 / 6.1 |
| `altair` | `6.3.0` (local) / `5.5.0` (Docker) | Biểu đồ tương tác tích hợp sẵn trong Streamlit | 6.1 |
| `pandas` | `3.0.1` (local) / `2.2.3` (Docker) | Biến đổi DataFrame hiển thị & tổng hợp KPI | 6.1 |
| `google-cloud-storage` | `3.17.2` | Upload/quản lý dữ liệu Raw, Processed, DLQ trên GCS | 1.2 |
| `google-cloud-bigquery` | `3.47.0` | Truy vấn & Load Parquet từ GCS vào BigQuery | 1.2 |
| `sqlfluff` | `TBD` | Lint SQL dialect `bigquery` (đã cấu hình trong `pyproject.toml`) | 4.1 / 7.1 |
| `httpx` / `aiolimiter` / `tenacity` | `0.29.0` / `1.3.0` / `9.2.1` (local) · `0.28.1` / `1.2.1` / `9.0.0` (Docker) | Async Crawler & Rate Limit/Retry | 1.3 / 2.3 |
| `respx` / `pytest-asyncio` | `0.23.1` / `1.5.0` (dev) | Mock HTTP bất đồng bộ trong CI | 2.3 |
| `apache/airflow` (Docker) | `2.10.4-python3.11` | Orchestration (`LocalExecutor`) | 1.3 |
| `postgres` (Docker) | `16.6-alpine` | Airflow Metadata DB (named volume `ext4`) | 1.3 |
| `dbt-bigquery` (`/opt/dbt_venv`) | `1.9.0` (`dbt-core 1.12.7`) | Transformation & SCD2 Snapshots (venv riêng) | 1.3 |
