# Tiki Price & Promotion Intelligence (Hybrid DE + AE Platform)

[![CI](https://github.com/anhvansan/tiki-pricing-intelligence/actions/workflows/ci.yml/badge.svg)](https://github.com/anhvansan/tiki-pricing-intelligence/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![dbt-bigquery](https://img.shields.io/badge/dbt--bigquery-1.9.0-FF694B?logo=dbt&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.4-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.44%2B-FF4B4B?logo=streamlit&logoColor=white)

> **End-to-End Price Tracking, Fake Promotion Detection & FinOps-Optimized Data Platform** thu thập dữ liệu giá/khuyến mãi công khai trên Tiki (5 ngành hàng, `3,428+` SKU), chuẩn hóa qua kiến trúc **GCS 2 tầng (`raw` JSONL.gz ➔ `processed` Parquet + DLQ/Drift) ➔ BigQuery (Partitioned & Clustered) ➔ dbt-bigquery (SCD2 + 30d Window Analytics) ➔ Airflow ➔ Streamlit & Discord Alerting**.

---

## Trạng thái dự án (Phase 1 MVP ➔ Phase 2 Data Gate)

| Giai đoạn                                     | Phạm vi                                                                                                                                                                                                                                         | Trạng thái                                                                |
| --------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| **Phase 1 — MVP (P1 + P5)**                   | Async Crawler, GCS 2 tầng + DLQ & Schema Drift, BigQuery Stage-and-Swap, dbt Staging/SCD2/Intermediate/Marts (`61/61` tests), Airflow Ingest & Transform DAGs, Discord Anti-Spam Alerting, Streamlit 3-Page FinOps Dashboard, GitHub Actions CI | **Hoàn tất End-to-End**                                                   |
| **Phase 2 — Advanced Analytics (P2, P3, P4)** | Price Elasticity Proxy (`P2`), Ad Visibility vs. Direct Discount ROI (`P3`), Brand Pricing Strategy Clustering & Promo Fatigue (`P4`), Executive Insight Memo                                                                                   | **Đang tự động tích lũy lịch sử 7–14 ngày** cho Cổng dữ liệu (`Task 4.0`) |

---

## 1. Business Context & Target Categories

Tiki không công khai lịch sử giá bán; mỗi ngày bỏ lỡ crawl là mất dữ liệu vĩnh viễn. Hệ thống giải quyết 2 bài toán cốt lõi ở Phase 1 (**P1, P5**) và mở đường cho 3 bài toán phân tích nâng cao ở Phase 2 (**P2, P3, P4**):

- **P1 — Price Tracking & Fake Promo Detection:** Theo dõi biến động giá hằng ngày và bóc tách chiêu trò nâng giá gốc (`original_price`) rồi treo mác giảm giá quanh năm (`is_fake_promo` so với `reference_price_30d`, yêu cầu $\ge 14$ ngày lịch sử).
- **P5 — Platform Reliability, Data Quality & FinOps:** Giám sát `coverage_rate`, `page_success_rate`, `dlq_rate`, `schema_drift_count`, lỗi nhập giá (`price_zscore_30d < -2.5`), và chi phí quét BigQuery.

| `category_id` | Ngành hàng                       | Nhóm (Tier)  | Lịch chạy (giờ VN)                 | Phạm vi crawl (`ADR-004`)                    |
| ------------- | -------------------------------- | ------------ | ---------------------------------- | -------------------------------------------- |
| `1815`        | Thiết Bị Số - Phụ Kiện Số        | **Hot**      | `08:30`, `12:30`, `18:30`, `22:30` | Top 25 trang (`1,000` SP, `sort=top_seller`) |
| `1520`        | Làm Đẹp - Sức Khỏe               | **Hot**      | `08:30`, `12:30`, `18:30`, `22:30` | Top 25 trang (`1,000` SP, `sort=top_seller`) |
| `1789`        | Điện Thoại - Máy Tính Bảng       | **Standard** | `09:00` hằng ngày                  | Top 3 trang (`100%` danh mục, `112` SP)      |
| `1846`        | Laptop - Máy Vi Tính - Linh Kiện | **Standard** | `09:00` hằng ngày                  | Top 25 trang (`1,000` SP, `sort=top_seller`) |
| `1883`        | Nhà Cửa - Đời Sống               | **Standard** | `09:00` hằng ngày                  | Top 25 trang (`1,000` SP, `sort=top_seller`) |

---

## 2. End-to-End Architecture

![End-to-End Architecture](docs/assets/tiki-architecture.svg)

---

## 3. Tech Stack & Key Engineering Decisions

| Tầng                     | Công nghệ chính                                            | Quyết định kỹ thuật nổi bật                                                                                                                                                                                                                                                                                                                                                                                         |
| ------------------------ | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Ingestion**            | `httpx`, `asyncio`, `aiolimiter`, `tenacity`               | Rate limit $\le 2\text{ req/s}$, exponential backoff tôn trọng `Retry-After`, circuit breaker ngắt sớm khi gặp chuỗi lỗi `429/403/5xx`.                                                                                                                                                                                                                                                                             |
| **Data Lake & Contract** | Pydantic v2, PyArrow, GCS (`jsonl.gz` + `parquet`)         | Tách `raw/` JSONL nén (chống crash khi API đổi schema) khỏi `processed/` Parquet (ép `pyarrow.Schema` cứng, cô lập dòng lỗi vào `rejected/` DLQ).                                                                                                                                                                                                                                                                   |
| **Warehouse & Load**     | BigQuery (`asia-southeast1`), Batch Load Job               | Nạp Parquet miễn phí qua Batch Load; cập nhật idempotent theo `(snapshot_date, run_slot, category_id)` bằng **Stage-and-Swap DML trong 1 transaction** (`DELETE` + `INSERT`).                                                                                                                                                                                                                                       |
| **Transformation**       | `dbt-bigquery` (`1.9.0`, `/opt/dbt_venv`)                  | Tính `snapshot_date` từ `crawled_at` theo `Asia/Ho_Chi_Minh` (không dùng `ds` của Airflow); SCD2 (`snp_product`, `snp_seller`) phân biệt `DROPPED_OUT_OF_TOP_N` vs `OUT_OF_STOCK` ([ADR-004](docs/adr/004-tiki-api-assumptions.md)); dùng `RANGE BETWEEN 30 PRECEDING AND 1 PRECEDING` với `UNIX_DATE` và **Self-join + `APPROX_QUANTILES`** thay `PERCENTILE_CONT` (không hỗ trợ `ORDER BY` window trên BigQuery). |
| **Orchestration**        | Apache Airflow `2.10.4` (`LocalExecutor`), Postgres `16.6` | Tách `tiki_ingest_hot`, `tiki_ingest_daily` và `tiki_transform_daily`; cô lập `dbt-bigquery` trong `/opt/dbt_venv` tránh xung đột phụ thuộc; Postgres chạy trên named volume `ext4` (WSL2 ổ D).                                                                                                                                                                                                                     |
| **Serving & Alerting**   | Streamlit + Altair (`--profile ui`), Discord Webhook       | `SELECT` cột tường minh + `WHERE snapshot_date BETWEEN @start_date AND @end_date`, cache 1 giờ trên RAM ([ADR-007](docs/adr/007-streamlit-serving.md)); cảnh báo Discord Webhook chống spam bằng `alert_state.json` ghi nguyên tử & cooldown 6 giờ ([ADR-008](docs/adr/008-alerting-design.md)).                                                                                                                    |
| **CI/CD & Guardrails**   | GitHub Actions, `ruff`, `pytest`, `sqlfluff`, Secret Guard | 3 job chạy 100% offline: `secret-scan` chặn `.env`/`secrets/`/token, `ruff` + `pytest` (mock HTTP `respx`), `sqlfluff parse` + `dbt parse --target ci`.                                                                                                                                                                                                                                                             |

---

## 4. Verified Phase 1 Benchmarks & SLOs (R14)

Số đo thực tế ghi nhận trong quá trình kiểm chứng Phase 1 MVP (`2026-12-01` ➔ `2026-12-02`, chi tiết tại [docs/benchmarks/results.md](docs/benchmarks/results.md)):

| Chỉ tiêu                               | Mục tiêu thiết kế                    | Kết quả đo thực tế                                                                                        | Ghi chú / Nguồn                                          |
| -------------------------------------- | ------------------------------------ | --------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| **BigQuery Partition + Cluster**       | Giảm bytes quét                      | **`-96.67%` bytes processed** (`19.71 MB` ➔ `0.63 MiB` ở mô phỏng 30 ngày / `123,240` dòng)               | `scripts/bq_cost_benchmark.py` (`use_query_cache=False`) |
| **dbt Quality Gate**                   | 100% test pass                       | **`61 / 61` passed** (`57` schema + `4` singular tests, `0` warning)                                      | `dbt test` (`50.06s`)                                    |
| **Streamlit FinOps Cache**             | $\le 50\text{ MB}$ / query           | **`0 B` quét thêm** khi hit `@st.cache_data(ttl=3600)` và khi đổi filter danh mục/`seller_group` trên RAM | FinOps Sidebar Telemetry                                 |
| **Crawl Health (`mart_crawl_health`)** | Coverage $\ge 95\%$, DLQ $< 1\%$     | **`93.1%` avg coverage · `95.3%` page OK · `0.00%` DLQ · `0` drift · `533 ms` latency** (`17/17` runs OK) | Snapshot `2026-12-01`–`12-02` (`3,428` SKU)              |
| **Resource Budget (WSL2 16GB RAM)**    | Tổng `core + ui` $\le 3.8\text{ GB}$ | **Core idle `1.11 GiB`** (`1,140.63 MiB`); Streamlit UI giới hạn **`mem_limit: 512m`** (`--profile ui`)   | `make disk-report` (`docker stats`)                      |
| **GitHub Actions CI**                  | Pass 100% offline                    | **`secret-scan` `4s` · `ruff + pytest` `31s` (`55 passed`) · `sqlfluff + dbt parse` `42s`**               | `.github/workflows/ci.yml`                               |

---

## 5. Dashboard & Alert Worker

Tầng phục vụ được tách riêng lớp truy vấn FinOps ([queries.py](src/dashboard/queries.py)) khỏi giao diện ([theme.py](src/dashboard/theme.py), [app.py](src/dashboard/app.py)): mọi câu SQL chỉ `SELECT` cột cần thiết, lọc `snapshot_date BETWEEN @start_date AND @end_date`, bọc `@st.cache_data(ttl=3600)` và lọc danh mục/`seller_group` hoàn toàn trên RAM:

1. **Trang 1 — Overview (Tổng quan giá & danh mục):** KPI tổng số SKU ngày gần nhất, giá bán trung bình, tỷ lệ đang giảm giá $\ge 10\%$, biểu đồ phân bổ theo `category_id` & `seller_group`, và bảng biến động giá `int_price_change_events`.

2. **Trang 2 — Promo Quality (Chất lượng khuyến mãi & Giảm giá ảo):** Thống kê tỷ lệ treo mác giảm giá, độ sâu giảm giá trung bình, **`30` SKU Flash Deal**, cùng bảng chi tiết giảm giá sâu có `ProgressColumn` và thanh trượt lọc tại RAM. Gắn guard quy tắc **R10**: chỉ số `is_fake_promo` chủ động hiển thị **`n/a`** kèm hộp thông báo giải thích khi chưa đủ `14` ngày lịch sử (`1/14` ngày) thay vì ép thành `0%` hay báo lỗi.

3. **Trang 3 — Crawl Health & Ops (Sức khỏe hệ thống & FinOps):** Theo dõi 5 chỉ tiêu SLO từ `mart_crawl_health`, Heatmap độ phủ theo `category × snapshot_date`, và khối **BigQuery FinOps Telemetry** ở sidebar hiển thị `bytes_processed` (**`0 B`** khi hit cache) + `query_ms`.

4. **Airflow & Discord Anti-Spam Alert Worker:** Tách `tiki_ingest_hot`, `tiki_ingest_daily` và `tiki_transform_daily` (`dbt source freshness ➔ dbt snapshot ➔ dbt build ➔ Discord alerts`). Cảnh báo Discord Webhook dùng Pydantic `SecretStr` che secret tuyệt đối khỏi log và file `alert_state.json` ghi nguyên tử áp dụng cooldown `6 giờ` để chống spam.

### Trang 1 — Overview (SKU, Giá bán, `seller_group` & Biến động giá)

![Streamlit Overview](docs/assets/streamlit_overview.png)

### Trang 2 — Promo Quality (Tỷ lệ khuyến mãi & Guard 14 ngày `is_fake_promo`)

![Streamlit Promo Quality](docs/assets/streamlit_promo_quality.png)

### Trang 3 — Crawl Health, Ops SLO & BigQuery FinOps Telemetry

![Streamlit Crawl Health](docs/assets/streamlit_crawl_health.png)
![BigQuery FinOps Telemetry](docs/assets/bigquery_finops_telemetry.png)

### Airflow Orchestration (`tiki_ingest_hot`, `tiki_ingest_daily` & `tiki_transform_daily`)

|          Hot Categories DAG (4x/ngày VN)           |        Daily Standard Categories DAG (09:00 VN)        |            Daily Transform & Alert DAG (09:15 VN)             |
| :------------------------------------------------: | :----------------------------------------------------: | :-----------------------------------------------------------: |
| ![Airflow Hot DAG](docs/assets/dag_ingest_hot.png) | ![Airflow Daily DAG](docs/assets/dag_ingest_daily.png) | ![Airflow Transform DAG](docs/assets/dag_transform_daily.png) |

### Discord Webhook Alerting (Anti-Spam Embeds)

![Discord Webhook Alerts](docs/assets/discord_alert.png)

---

## 6. Quickstart & Makefile Operations

### Yêu cầu môi trường

- Python `>= 3.11`, Docker Engine (Ubuntu WSL2), tài khoản GCP (GCS bucket + BigQuery cùng region `asia-southeast1`) và file Service Account JSON tại `secrets/gcp_sa.json`.

### Chạy nhanh trong 5 lệnh (Quickstart trên máy sạch)

```bash
# 1. Sao chép cấu hình mẫu, điền GCP_PROJECT_ID / GCS_BUCKET_NAME và đặt key vào secrets/gcp_sa.json
# (Muốn bắn cảnh báo Discord thật: điền DISCORD_WEBHOOK_URL=... và đặt ALERT_DRY_RUN=false)
cp .env.example .env

# 2. Xác minh kết nối GCS + BigQuery khớp region asia-southeast1
make gcp-check

# 3. Dựng stack Airflow + Postgres (profile core, named volume ext4)
make up

# 4. Chạy tầng Warehouse dbt (SCD2 snapshots + 10 models + 61 data tests)
make dbt-build

# 5. Bật Streamlit Dashboard (cổng 8501, mem_limit 512m) — hoặc chạy local không cần Docker: make ui-local
make ui
# -> http://localhost:8501
```

_(Kiểm thử offline trên máy local không cần Docker hay mạng: `make lint && make test && make secret-scan`.)_

### Lệnh thao tác chuẩn (`Makefile`)

| Lệnh                                             | Mục đích                                                                 |
| ------------------------------------------------ | ------------------------------------------------------------------------ |
| `make help`                                      | Liệt kê toàn bộ target hỗ trợ trong repo                                 |
| `make lint`                                      | Chạy `ruff check .` (và `sqlfluff parse` nếu đã cài `sqlfluff`)          |
| `make test`                                      | Chạy toàn bộ unit test offline (`pytest -q`)                             |
| `make secret-scan`                               | Chạy Secret Guard (`scripts/check_secrets.py`) kiểm tra trước khi commit |
| `make gcp-check`                                 | Kiểm tra kết nối GCS + BigQuery và xác minh trùng region                 |
| `make bq-bench`                                  | Chạy benchmark `total_bytes_processed` trước/sau Partition + Cluster     |
| `make up` / `make down`                          | Dựng / tắt stack Airflow (`postgres`, `webserver`, `scheduler`)          |
| `make ui` / `make ui-down`                       | Bật / tắt Streamlit container dưới `--profile ui` (`mem_limit: 512m`)    |
| `make ui-local`                                  | Chạy Streamlit trực tiếp trên Python local (`http://localhost:8501`)     |
| `make crawl CATEGORY=1789 SLOT=daily`            | Chạy tay bước crawl một danh mục ra `.jsonl.gz`                          |
| `make validate-parquet CATEGORY=1789 SLOT=daily` | Validate Pydantic, khử trùng, xuất Parquet & upload GCS                  |
| `make load CATEGORY=1789 SLOT=daily`             | Nạp Parquet từ GCS vào BigQuery theo Stage-and-Swap                      |
| `make dbt-build` / `make dbt-test`               | Chạy `dbt snapshot` + `dbt build` / `dbt test` trong `/opt/dbt_venv`     |
| `make alert-test`                                | Kiểm thử thông điệp Discord ở chế độ `dry-run`                           |
| `make disk-report`                               | Báo cáo dung lượng WSL2/C:/D:, `docker system df` và RAM container       |

---

## 7. Limitations & What I'd Do at 100x

1. **Giới hạn của API Listing công khai:** API chỉ trả về **1 seller thắng Buy Box** cho mỗi SKU (không quan sát được cuộc chiến giá giữa nhiều seller cùng bán 1 mã), `list_price` luôn bằng `0` nên phải dùng `original_price`, và `seller_type` là `null` (`100%`) nên phải phân loại qua `seller_id = 1` và `tiki_verified` ([ADR-004](docs/adr/004-tiki-api-assumptions.md)).
2. **Thiên lệch chọn mẫu Top $N$ (`DROPPED_OUT_OF_TOP_N`):** 4 danh mục lớn được giới hạn `max_pages = 25` (`1,000` SP đầu bảng `top_seller`); SKU biến mất khỏi snapshot ngày hôm sau được gắn nhãn `DROPPED_OUT_OF_TOP_N` thay vì giả định hết hàng.
3. **Grain đóng cửa hằng ngày (`daily_closing`):** Phase 1 chọn 1 bản ghi cuối ngày/SKU nên các đợt Flash Deal ngắn trong ngày có thể không còn dấu vết ở bản ghi cuối ngày; mở rộng lên 100x sẽ tách thêm fact intraday theo `run_slot`.
4. **Mở rộng quy mô 100x:** Chuyển crawler sang Cloud Run Jobs / Kubernetes phân tán theo danh mục, dùng GCS Pub/Sub event-driven load thay batch cron trên 1 máy WSL2, chuyển `alert_state` từ file JSON sang Redis/PostgreSQL, và bật incremental merge trên `int_daily_product_metrics` / `fct_product_daily` khi dữ liệu vượt hàng triệu dòng/ngày.
