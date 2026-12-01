# Benchmark Tối ưu BigQuery — Partitioning & Clustering (Task 3.3)

- **Ngày đo:** `2026-12-01`
- **Project / Region:** `tiki-price-intel-dev` / `asia-southeast1`
- **Script thực thi:** `scripts/bq_cost_benchmark.py` (tắt query cache: `use_query_cache=False`, tự động xóa các bảng tạm `_bench_*` sau khi đo)

## 1. Xác minh thiết kế bảng đích (`tiki_raw.raw_listings`)

- **Full Table ID:** `tiki-price-intel-dev:tiki_raw.raw_listings`
- **Số dòng / Dung lượng hiện có:** `4,108` rows / `1,542,336` bytes (~`1.47 MiB`)
- **Partitioning:** `DAY(snapshot_date)`
- **Clustering:** `['category_id', 'brand_name']`

## 2. Kết quả đo `total_bytes_processed` & `total_bytes_billed`

Truy vấn thử nghiệm (`use_query_cache=False`):
```sql
SELECT product_id, name, price, original_price, discount_rate
FROM `<table>`
WHERE snapshot_date = DATE '2026-12-01'
  AND category_id = '1789'
  AND brand_name = 'Samsung'
```

| Thí nghiệm | Biến thể bảng | Số dòng quét nền | Rows trả về | `total_bytes_processed` | `total_bytes_billed` | Nguồn đo | Giảm bytes quét |
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- |
| **A — Dữ liệu thật 1 ngày** | Unoptimized (không partition/cluster) | `4,108` | `39` | `656,901 B` | `10,485,760 B` (`10 MiB`) | `QueryJob` | — |
| **A — Dữ liệu thật 1 ngày** | `PARTITION BY snapshot_date CLUSTER BY category_id, brand_name` | `4,108` | `39` | `656,792 B` | `10,485,760 B` (`10 MiB`) | `QueryJob` | **`0.02%`** |
| **B — Mô phỏng 30 ngày từ dữ liệu thật** | Unoptimized (không partition/cluster) | `123,240` (`30 × 4,108`) | `39` | `19,707,030 B` (`~18.79 MiB`) | `19,922,944 B` (`19 MiB`) | `QueryJob` | — |
| **B — Mô phỏng 30 ngày từ dữ liệu thật** | `PARTITION BY snapshot_date CLUSTER BY category_id, brand_name` | `123,240` (`30 × 4,108`) | `39` | `656,792 B` (`~0.63 MiB`) | `10,485,760 B` (`10 MiB`) | `QueryJob` | **`96.67%`** |

## 3. Diễn giải trung thực theo quy tắc R14

1. **Ở thí nghiệm A (1 ngày dữ liệu thực tế `4,108` dòng):** Mức giảm chỉ là **`0.02%`** (`656,901 B` ➔ `656,792 B`) vì hiện mới có đúng `1` ngày (`2026-12-01`) và dung lượng cả bảng (`1.54 MB`) nhỏ hơn kích thước một block lưu trữ tối thiểu của BigQuery, nên clustering chưa thể tách block nhỏ hơn nữa.
2. **Ở thí nghiệm B (khi tích lũy đủ 30 ngày — `123,240` dòng):** `PARTITION BY snapshot_date` cắt bỏ `29/30` phân vùng không liên quan ngay trước khi đọc, giúp `total_bytes_processed` giảm từ **`19,707,030 B`** xuống còn **`656,792 B`** (**giảm `96.67%`**) và `total_bytes_billed` giảm từ `19 MiB` xuống mức tối thiểu `10 MiB`/truy vấn. Khi dữ liệu lớn hơn nhiều tháng/năm hoặc mở rộng `max_pages`, hiệu quả của `CLUSTER BY category_id, brand_name` sẽ tiếp tục cộng hưởng thêm bên trong từng partition.
3. **Lưu ý nguồn số đo:** Lệnh `INFORMATION_SCHEMA.JOBS_BY_USER` trả về rỗng ngay tại thời điểm truy vấn (do độ trễ cập nhật view hệ thống hoặc quyền job listing), nên script tự động ghi nhận trực tiếp từ `QueryJob.total_bytes_processed` / `total_bytes_billed` (cùng số liệu chính thức của BigQuery job API).
