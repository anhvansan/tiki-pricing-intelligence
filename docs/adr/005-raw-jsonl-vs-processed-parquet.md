# ADR-005 — Lưu trữ 2 tầng định dạng: Raw JSONL nén (`.jsonl.gz`) vs. Processed Parquet (`.parquet`)

- Trạng thái: Accepted
- Ngày: 2026-12-01

## Bối cảnh
API Tiki Public Listing có thể thay đổi cấu trúc âm thầm (Schema Drift) hoặc xuất hiện các bản ghi lỗi kiểu dữ liệu / giá âm. Nếu ép kiểu sang bảng cột (Parquet) ngay tại bước crawl hoặc ngược lại chỉ lưu JSONL rồi để BigQuery tự suy diễn schema (`autodetect`), pipeline sẽ dễ gãy khi API đổi trường hoặc đoán sai kiểu cột (đặc biệt khi một cột như `seller_type` toàn `null`).

## Các phương án (>= 2, ưu/nhược)
1. **Phương án A — Chỉ lưu JSONL nén (`.jsonl.gz`) rồi load thẳng BigQuery bằng `autodetect`:**
   - *Ưu điểm:* Ít code trung gian.
   - *Nhược điểm:* Không có lớp chặn chất lượng trước Warehouse; cột toàn `null` (như `seller_type`) hoặc biến động kiểu dữ liệu gây lỗi load hoặc sai schema trên BigQuery; đọc JSONL chậm và tốn băng thông hơn Parquet.
2. **Phương án B — Tách 2 tầng lưu trữ trên GCS (`raw/*.jsonl.gz` ➔ Validate + DLQ ➔ `processed/*.parquet`):**
   - *Ưu điểm:* Tầng `raw/` giữ nguyên bản JSON gốc từ API để **replay** không mất dữ liệu khi đổi logic parser; tầng `processed/` dùng **PyArrow Schema tường minh** (`TIKI_LISTING_V1_ARROW_SCHEMA`, nén `snappy`), đảm bảo kiểu dữ liệu cứng (`INT64`, `TIMESTAMP(UTC)`, `DATE32`) trước khi load BigQuery và cô lập bản ghi lỗi vào `rejected/`.
   - *Nhược điểm:* Tốn thêm một bước chuyển đổi Python (`parquet_writer.py`) và lưu song song 2 bản sao trên GCS (chi phí lưu trữ không đáng kể vì JSONL đã nén gzip và Parquet nén snappy).

## Bằng chứng (số đo thực tế tại Task 3.1)
- Kiểm chứng trên phân vùng thật danh mục `1789` (`snapshot_date=2026-12-01`, `run_slot=1400`):
  - `raw=112` ➔ `valid=112` ➔ `dedup=112` ➔ `rejected=0` ➔ `drift=0`.
  - File `listings.parquet` có đúng `29` cột với schema tường minh; cột `seller_type` (100% `null` trong thực tế) vẫn giữ nguyên kiểu `string` thay vì bị suy diễn thành `null`.
  - Unit test `tests/unit/test_parquet_writer.py` kiểm chứng schema khớp 100% ngay cả khi bảng rỗng (`0` dòng) hoặc các cột nullable toàn `None`, đồng thời cô lập chính xác 3 lỗi (`missing_id`, `negative_price`, `corrupt_json`) sang `rejected_*.jsonl.gz`.
- Benchmark BigQuery tại `scripts/bq_cost_benchmark.py` (`docs/benchmarks/bq_optimization.md`, Task 3.3): xác nhận `tiki_raw.raw_listings` có `PARTITION BY snapshot_date` + `CLUSTER BY category_id, brand_name`. Trên dữ liệu 1 ngày (`4,108` dòng) giảm `0.02%` (`656,901 B` ➔ `656,792 B`) do chỉ có 1 partition nhỏ; trên mô hình 30 ngày (`123,240` dòng) giảm **`96.67%`** (`19,707,030 B` ➔ `656,792 B`).

## Quyết định & Hệ quả
- **Chọn Phương án B:**
  1. Crawler (`src/crawler/run.py`) chỉ ghi `raw/.../listings.jsonl.gz` + `_metadata.json` nguyên bản.
  2. Loader (`src/loader/parquet_writer.py`) đọc `.jsonl.gz`, chạy `detect_schema_drift` + `validate_listings` (Pydantic), khử trùng `product_id` (giữ `position` nhỏ nhất), ghi `processed/.../listings.parquet` theo `TIKI_LISTING_V1_ARROW_SCHEMA` (Snappy), và đẩy dòng lỗi ra `rejected/.../rejected_<run_id>.jsonl.gz`.
  3. `src/loader/gcs_uploader.py` đẩy idempotent toàn bộ artifact (`raw/`, `processed/`, `rejected/`, `ops/schema_drift/`) lên GCS bucket theo đúng cấu trúc partition.

## Điều kiện xem xét lại
- Nếu kích thước dữ liệu tăng vượt nhiều GB/ngày khiến xử lý single-node Python/PyArrow chậm, có thể chuyển bước Validate ➔ Parquet sang DuckDB hoặc Spark mà vẫn giữ nguyên bố cục 2 tầng trên GCS.
