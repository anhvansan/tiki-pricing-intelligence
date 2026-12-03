# ADR-007 — Thiết kế Tầng Serving Streamlit, FinOps Caching & Docker Profile UI

- Trạng thái: Accepted
- Ngày: 2026-12-02

## Bối cảnh
Tầng Serving cần hiển thị dữ liệu từ các bảng Marts/Intermediate trên BigQuery (`fct_product_daily`, `int_price_change_events`, `mart_promo_quality`, `mart_crawl_health`) cho 2 nhóm người dùng (Pricing/Category Manager và Data/Analytics Engineer) trên máy cá nhân 16GB RAM (Windows + Docker Engine trong Ubuntu WSL2) mà vẫn kiểm soát chặt chẽ chi phí quét BigQuery (R7).

## Các phương án (>= 2, ưu/nhược)
1. **Phương án A — Looker Studio (BI kéo thả trên Cloud):**
   - *Ưu điểm:* Không cần tự viết giao diện.
   - *Nhược điểm:* Không quản lý được layout, công thức xử lý `NULL` (`"n/a"` khi chưa đủ 14 ngày lịch sử) và logic cache hoàn toàn bằng code Git; khó kiểm soát chính xác mỗi lượt bấm filter có phát sinh query lại lên BigQuery hay không.
2. **Phương án B — Streamlit Multipage (`st.navigation`) + Altair + BigQuery FinOps Layer (`src/dashboard/queries.py`) + Docker `--profile ui`:**
   - *Ưu điểm:* Toàn bộ SQL, cache TTL (`@st.cache_data(ttl=3600)`), semantic palette (`theme.py`) và logic biến đổi được version bằng Git và test offline bằng `pytest`. Tách lớp `queries.py` dùng `SELECT` cột tường minh + `WHERE snapshot_date BETWEEN @start_date AND @end_date`, lọc `category_id` và `seller_group` trên RAM để tránh quét lại BigQuery khi người dùng đổi bộ lọc. Chạy dưới `--profile ui` (`mem_limit: 512m`) nên không tốn RAM khi tắt dashboard.
   - *Nhược điểm:* Tự bảo trì mã nguồn UI Python; cần xử lý tương thích phiên bản giữa môi trường Windows local và Docker container.

## Bằng chứng (khảo sát môi trường thực tế)
- Môi trường Python local (`3.13.11`) cài sẵn `streamlit 1.67.0`, `altair 6.3.0`, `pandas 3.0.1`, `google-cloud-bigquery 3.47.0` (chưa cài `plotly` và `db-dtypes`).
- Đọc kết quả BigQuery trực tiếp bằng `[dict(row) for row in job.result()]` ➔ `pd.DataFrame` loại bỏ hoàn toàn phụ thuộc `db-dtypes` ở local mà vẫn thu thập đầy đủ `total_bytes_processed` và `total_bytes_billed` để hiển thị FinOps telemetry trên sidebar.
- Dùng `altair` (được Streamlit đóng gói sẵn cả ở local lẫn Docker) giúp `streamlit run src/dashboard/app.py` chạy được ngay cả trực tiếp trên Windows lẫn trong Docker `--profile ui`.

## Quyết định & Hệ quả
Chọn **Phương án B**:
- Tách `src/dashboard/queries.py` (SQL tường minh không `SELECT *`, lọc `snapshot_date`, `@st.cache_data(ttl=3600)`, hàm thuần xử lý KPI/lọc trên RAM) khỏi `src/dashboard/theme.py` và 3 trang trong `src/dashboard/pages/`.
- Hiển thị rõ `"n/a"` và thông báo giải thích khi `is_fake_promo` chưa đủ 14 ngày lịch sử (`has_sufficient_history = FALSE`).
- Đóng gói `infra/streamlit/Dockerfile` (pin `python:3.11.11-slim`, `streamlit==1.44.1`, non-root user) và service `streamlit` trong `docker-compose.yml` dưới `profiles: ["ui"]` (`mem_limit: 512m`).

## Điều kiện xem xét lại
- Khi dữ liệu vượt quá vài trăm nghìn dòng trong cửa sổ ngày chọn (cân nhắc tổng hợp trước ở bảng Marts thay vì kéo chi tiết SKU lên RAM).
- Khi qua Cổng dữ liệu (Task 4.0) và triển khai trang Advanced Analytics (Phase 2).
