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
| `pyarrow` | `25.0.1` | Xuất Parquet chuẩn schema | 1.1 (local) |
| `scikit-learn` | `1.9.0` | Phân cụm chiến lược giá (P4) | 1.1 (local) |
| `streamlit` | `1.67.0` | Dashboard Serving Layer | 1.1 (local) |
| `google-cloud-storage` | `3.17.2` | Upload/quản lý dữ liệu Raw, Processed, DLQ trên GCS | 1.2 |
| `google-cloud-bigquery` | `3.47.0` | Truy vấn & Load Parquet từ GCS vào BigQuery | 1.2 |
| `sqlfluff` | `TBD` | Lint SQL dialect `bigquery` (đã cấu hình trong `pyproject.toml`) | 4.1 / 7.1 |
| `httpx` / `aiolimiter` / `tenacity` / `respx` | `TBD` | Async Crawler & HTTP mock | 2.3 |
| `apache/airflow` (Docker) | `TBD` | Orchestration (`LocalExecutor`) | 1.3 |
| `postgres` (Docker) | `TBD` | Airflow Metadata DB | 1.3 |
| `dbt-bigquery` (`/opt/dbt_venv`) | `TBD` | Transformation & SCD2 Snapshots | 1.3 / 4.1 |
