# ADR-001 — Kiến trúc Hybrid DE + AE (GCS + BigQuery + Airflow + dbt + Streamlit) & Phân kỳ MVP

- Trạng thái: Accepted
- Ngày: 2026-11-30

## Bối cảnh
Dự án Tiki Price & Promotion Intelligence phục vụ đồng thời hai mục tiêu: (1) đạt chuẩn kỹ thuật của **Data Engineer (DE)** (thu thập bất đồng bộ, Data Contract + DLQ, hồ sơ lưu trữ 2 tầng, Orchestration, FinOps) và (2) đáp ứng chiều sâu nghiệp vụ của **Analytics Engineer (AE)** (SCD Type 2, phát hiện giảm giá ảo, phân tích co giãn giá, Ad ROI, phân cụm chiến lược). Hệ thống vận hành trên máy cá nhân 16GB RAM (Windows + Docker Engine trong Ubuntu WSL2 trên ổ D) với ngân sách cloud tối ưu trong Free Tier GCP.

## Các phương án (>= 2, ưu/nhược)
1. **Phương án A — Local-only (DuckDB + Cron + Metabase/Looker Studio):**
   - *Ưu điểm:* Không tốn cấu hình GCP, chạy hoàn toàn offline.
   - *Nhược điểm:* Thiếu kỹ năng cloud thực tế (GCS Batch Load, BigQuery Partitioning/Clustering, `INFORMATION_SCHEMA.JOBS`, Custom Quota); công cụ BI kéo thả không quản lý được bằng Git và khó kiểm soát cache query.
2. **Phương án B — Cloud-native Hybrid (GCS + BigQuery + Airflow Docker `LocalExecutor` + `dbt-bigquery` + Streamlit):**
   - *Ưu điểm:* Khớp trực tiếp stack tuyển dụng DE & AE thực tế; giữ nguyên bản Raw `.jsonl.gz` trên GCS chống schema drift và xuất Processed `.parquet` để nạp BigQuery miễn phí qua Batch Load Job; toàn bộ tầng Serving (Streamlit) quản lý bằng code (`st.cache_data`) để kiểm soát chi phí quét BigQuery.
   - *Nhược điểm:* Cần quản lý bộ nhớ Docker chặt chẽ trên máy 16GB RAM và thiết lập rào chắn chi phí GCP.

## Bằng chứng (số đo / khảo sát thực tế)
- Khảo sát mẫu `page_001.json` cho thấy API trả về trường lồng nhau và một số giá trị mặc định/null đặc thù (`list_price = 0`, `seller = null`), đòi hỏi tách tầng Raw bất biến (`.jsonl.gz`) trước khi ép schema cứng sang `.parquet`.
- Ngân sách container Docker cho Airflow (`postgres` 384M + `webserver` 1024M + `scheduler` 1536M) + Streamlit (`512M`) ước tính ~3.45 GB, nằm gọn trong giới hạn 8GB WSL2 của máy 16GB RAM.
- BigQuery Free Tier miễn phí 10 GB lưu trữ/tháng và 1 TB query/tháng, đủ cho phạm vi 5 danh mục khi áp dụng Partitioning, Clustering và Custom Quota.

## Quyết định & Hệ quả
- **Chọn Phương án B:** Sử dụng **GCS + BigQuery + Airflow (`LocalExecutor`) + `dbt-bigquery` + Streamlit**.
- **Chiến lược phân kỳ MVP ➔ Advanced:** Triển khai **Phase 1 (MVP: P1 + P5)** trước để đưa crawler chạy tự động và tích lũy lịch sử giá ngay; chỉ mở khóa **Phase 2 (P2, P3, P4)** sau khi vượt qua **Cổng quyết định dữ liệu (Data Gate, 7–14 ngày)** nhằm tránh phân tích sai trên dữ liệu thiếu độ phủ.
- **Hệ quả kỹ thuật:** Bắt buộc tuân thủ hàng rào FinOps (Budget Alert + Custom Quota ở Task 1.2) và kỷ luật cấu trúc repo ngay từ Task 1.1 (`pyproject.toml`, `.gitignore`, `src/common/config.py`).

## Điều kiện xem xét lại
- Khi dữ liệu vượt ngưỡng 10 GB lưu trữ/tháng trên BigQuery hoặc cần đa người dùng đồng thời trên dashboard (có thể cân nhắc thêm lớp mart tổng hợp định kỳ hoặc chuyển BI chuyên dụng).
- Khi kết quả Data Gate (Task 4.0) cho thấy tỷ lệ `quantity_sold` hoặc `is_ad` không đủ ý nghĩa thống kê cho P2/P3.
