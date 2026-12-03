# Benchmark Tổng thể & SLO Thực tế — Phase 1 MVP (Task 7.3)

- **Ngày tổng hợp:** `2026-12-03`
- **Phạm vi dữ liệu thực tế:** `2026-12-01` ➔ `2026-12-02` (`3,428` SKU ở snapshot gần nhất trên 5 danh mục mục tiêu, đang tiếp tục tích lũy tự động qua Airflow cho Cổng dữ liệu 7–14 ngày ở Task 4.0).
- **Nguyên tắc R14:** Toàn bộ số liệu dưới đây là số đo thực tế đã quan sát từ BigQuery `QueryJob`, `dbt test`, Streamlit FinOps Telemetry, `docker stats` và GitHub Actions CI — không làm đẹp số liệu.

---

## 1. Bảng đối chiếu SLO thực tế (Mục 1.4)

| Nhóm | Chỉ tiêu (SLI) | Mục tiêu (SLO) | Kết quả đo thực tế (Phase 1 MVP) | Nguồn kiểm chứng |
| ----- | ----- | ----- | ----- | ----- |
| **Coverage** | `avg_coverage_rate` trên 5 danh mục | $\ge 95\%$ | **`93.1%`** (`2026-12-01`–`2026-12-02`, `17/17` runs OK; danh mục `1520`/`1846` ngày `12-02` bị tụt tạm thời do chạy 1 slot thử nghiệm) | `mart_crawl_health` / Streamlit Trang 3 |
| **Reliability** | `page_success_rate` (HTTP 200 OK) | $\ge 98\%$ | **`95.3%`** (`avg_latency_ms = 533 ms`, đang theo dõi để ổn định $\ge 98\%$ qua 7 ngày) | `mart_crawl_health` / Streamlit Trang 3 |
| **Data Quality** | `dlq_rate` (`rejected_count / total`) | $< 1\%$ | **`0.00%`** (`0` dòng lỗi vào `rejected/` ở cửa sổ đo; `61/61` dbt tests pass) | `mart_crawl_health` & `dbt test` (`57` schema + `4` singular) |
| **Schema Drift** | `total_schema_drifts` so với Contract `v1` | `0` drift / 100% log & alert | **`0` drift** (100% thay đổi được bắt bởi `src/crawler/drift.py` & rule `schema_drift`) | `mart_crawl_health` / `tests/unit/test_drift.py` |
| **FinOps (BQ)** | Tối ưu `total_bytes_processed` & Dashboard cache | $\le 50\text{ MB}$ / truy vấn | **`656,792 B` (`~0.63 MiB`)** sau Partition + Cluster (**giảm `96.67%`** từ `19,707,030 B` trên mô phỏng 30 ngày / `123,240` dòng); Streamlit hit cache **`0 B`** | `scripts/bq_cost_benchmark.py` (`use_query_cache=False`) & FinOps Telemetry |
| **Resource (RAM)** | Tổng RAM container `core` ở trạng thái idle | $\le 3.8\text{ GB}$ (cùng UI `512M`) | **`1,140.63 MiB` (`≈ 1.11 GiB`)** cho `core` (`scheduler 367.2MiB` + `webserver 720.2MiB` + `postgres 53.23MiB`); `streamlit` giới hạn cứng `mem_limit: 512m` dưới `--profile ui` | `make disk-report` (`docker stats --no-stream`) & `docker-compose.yml` |
| **CI/CD** | Thời gian & độ phủ kiểm tra tự động | Xanh 100% offline | **`secret-scan` `4s` · `ruff + pytest` `31s` (`55 passed, 1 skipped`) · `sqlfluff + dbt parse` `42s`** | GitHub Actions `.github/workflows/ci.yml` |

---

## 2. Chi tiết các bài đo chính

### 2.1 BigQuery Partitioning & Clustering (`scripts/bq_cost_benchmark.py`)
- **Truy vấn chuẩn:** Lọc `snapshot_date = DATE '2026-12-01' AND category_id = '1789' AND brand_name = 'Samsung'` với `use_query_cache=False`.
- **1 ngày thực tế (`4,108` rows / `1.47 MiB`):** `656,901 B` ➔ `656,792 B` (giảm `0.02%` vì toàn bảng nhỏ hơn kích thước 1 block lưu trữ tối thiểu của BigQuery).
- **Mô phỏng 30 ngày (`123,240` rows):** `19,707,030 B` (`~18.79 MiB`) ➔ `656,792 B` (`~0.63 MiB`), **giảm `96.67%`** byte quét (`total_bytes_billed` giảm từ `19 MiB` xuống `10 MiB`).

### 2.2 Tầng dbt Quality Gate (`dbt test`)
- **Tổng số test:** `61/61` pass (`0` warning, `0` error trong `50.06s`), bao gồm `57` generic schema tests và `4` singular tests:
  - `assert_fct_product_daily_price_and_discount_bounds` (`1.77s`)
  - `assert_fake_promo_null_when_insufficient_history` (`1.88s`)
  - `assert_scd2_single_current_row` (`1.57s`)
  - `assert_reconcile_fct_vs_stg_product_counts` (`1.94s`)

### 2.3 Bước tiếp theo sau khi tích lũy 7–14 ngày
- Chạy `scripts/data_gate_report.py` ở **Task 4.0** để đo tỷ lệ biến thiên `quantity_sold`, số SKU đổi giá và `is_ad`, quyết định phạm vi **Phase 2 (P2/P3/P4)** rồi cập nhật lại bảng SLO sau 7 ngày chạy liên tục.
