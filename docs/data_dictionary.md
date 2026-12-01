# Data Dictionary — Tiki Public Listing API (`tiki_listing.v1`)

> Tài liệu này ghi nhận kết quả khảo sát thực tế từ `scripts/explore_api.py` ngày `2026-12-01` trên 5 danh mục (`1815`, `1520`, `1789`, `1846`, `1883`, tổng `1.184` bản ghi ở các trang 1–3 cho cả `sort=default` và `sort=top_seller`), kết hợp mẫu fixture `tests/fixtures/page_001.json` (`40` bản ghi). Tuân thủ quy tắc **R1** (không suy đoán trường API).

## 1. Thông số Endpoint & Hành vi HTTP

- **Endpoint:** `GET https://tiki.vn/api/personalish/v1/blocks/listings`
- **Query params chính:** `limit=40`, `include=advertisement`, `aggregations=2`, `category=<id>`, `urlKey=<url_key>`, `page=<1..N>`, `sort=<default|top_seller>`, `delivery_zone=<json>`
- **Header quan trọng:** Sử dụng `User-Agent: Mozilla/5.0` + `Accept: application/json` cho `30/30` request `200 OK` (0 lỗi 429/403 ở tốc độ ~1.2 req/s). Lưu ý: gửi `User-Agent` Chrome desktop dài (`Chrome/131.0.0.0 ...`) bị `Byte-nginx` trả `403`.
- **Top-level JSON keys (11 keys):** `amplitude`, `block`, `data`, `experiment_variants`, `filters`, `items`, `model_debug`, `paging`, `sort_options`, `trace_id`, `widgets`.

## 2. Kết quả đo thực tế trên 5 danh mục (Trang 1–3, `limit=40`)

| `category_id` | Tier | `sort_mode` | HTTP OK | Latency TB | `paging.total` | `last_page` | `list_price == 0` | `quantity_sold != null` | `is_ad = 1` (Top 20 / All) |
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- |
| `1815` | `hot` | `default` | `3/3` | `270.7 ms` | `2000` | `50` | `100.0%` | `95.0%` | `0/20` (`0/120`) |
| `1815` | `hot` | `top_seller` | `3/3` | `105.7 ms` | `2000` | `50` | `100.0%` | `97.5%` | `0/20` (`0/120`) |
| `1520` | `hot` | `default` | `3/3` | `163.0 ms` | `2000` | `50` | `100.0%` | `100.0%` | `0/20` (`0/120`) |
| `1520` | `hot` | `top_seller` | `3/3` | `107.0 ms` | `2000` | `50` | `100.0%` | `100.0%` | `0/20` (`0/120`) |
| `1789` | `standard` | `default` | `3/3` | `178.3 ms` | `112` | `3` | `100.0%` | `34.8%` | `0/20` (`0/112`) |
| `1789` | `standard` | `top_seller` | `3/3` | `142.5 ms` | `112` | `3` | `100.0%` | `29.5%` | `0/20` (`0/112`) |
| `1846` | `standard` | `default` | `3/3` | `235.2 ms` | `2000` | `50` | `100.0%` | `87.5%` | `0/20` (`0/120`) |
| `1846` | `standard` | `top_seller` | `3/3` | `197.3 ms` | `2000` | `50` | `100.0%` | `98.3%` | `0/20` (`0/120`) |
| `1883` | `standard` | `default` | `3/3` | `153.4 ms` | `2000` | `50` | `100.0%` | `99.2%` | `0/20` (`0/120`) |
| `1883` | `standard` | `top_seller` | `3/3` | `110.6 ms` | `2000` | `50` | `100.0%` | `99.2%` | `0/20` (`0/120`) |

## 3. Giải đáp 5 giả thuyết & câu hỏi mở (U1–U5)

| ID | Kết quả xác minh thực tế | Hệ quả thiết kế |
| ----- | ----- | ----- |
| **U1 (`delivery_zone`)** | Thử nghiệm trên `1789` (`top_seller`, trang 1) giữa HCM (`region=79`) và HN (`region=01`): `40/40` sản phẩm trùng nhau, **`0` khác biệt** về `price` và `availability`. | Vẫn cố định `delivery_zone` HCM trong `config/categories.yaml` để đảm bảo reproducibility. |
| **U2 (`quantity_sold != null`)** | 4/5 danh mục có tỷ lệ rất cao (`1520`: `100%`, `1883`: `99.2%`, `1815`: `95–97.5%`, `1846`: `87.5–98.3%`); riêng `1789` là `29.5–34.8%` (`paging.total = 112`). Cấu trúc trả về là object `{"text": "Đã bán 110", "value": 110}` hoặc `null`. | P2 (Elasticity) và P4 (Promo Fatigue) khả thi tốt trên nhóm danh mục có `quantity_sold` cao; Task 4.0 sẽ đánh giá thêm biến động theo ngày. |
| **U3 (`is_ad` ở `default` vs `top_seller`)** | Cả `advertisement` (`None` 100%) và `impression_info[0].metadata.is_ad` (`0` ở 100% trong `1.184` bản ghi) đều trả **`0` quảng cáo** ở cả `sort=default` lẫn `sort=top_seller`. | Chuyển mặc định sang `sort=top_seller` để ổn định thứ hạng sản phẩm bán chạy và độ phủ `quantity_sold` cao hơn (`1846`: `98.3%` vs `87.5%`). Bài toán **P3 (Ad ROI)** dự kiến **thu hẹp / tạm hoãn** ở Data Gate (Task 4.0) nếu `is_ad=1` tiếp tục bằng `0`. |
| **U4 (`seller_id = 1` & `seller_type`)** | `seller` là `null` (`100%`) và `seller_type` là **`null` ở `100%` (`1.184/1.184`)** bản ghi. `seller_id = 1` đúng là **Tiki Trading** (bán trực tiếp các sản phẩm flagship Apple/Logitech...). `impression_info[0].metadata` có `tiki_verified` (`0/1`), `is_official_store` (`0`), `is_trusted_store` (`0`). | **Không thể dùng `seller_type = 'OFFICIAL_STORE'`** như dự kiến ban đầu (R1!). Quy tắc `seller_group` chốt lại thành: `seller_id = 1` ➔ `Tiki Trading`; `tiki_verified = 1` (hoặc `is_official_store = 1`) ➔ `Verified Store`; còn lại ➔ `Marketplace`. |
| **U5 (`is_flash_deal`, rate limit, `max_pages`)** | `badges_new` có các mã: `tikinow` (790), `authentic_brand` (1164), `brand_name` (1182), `delivery_info_badge` (392), `text_deal` (5), v.v. `1789` có `last_page = 3` (`112` SP); 4 danh mục còn lại chạm trần API `last_page = 50` (`2.000` SP). Tốc độ ~`1.2 req/s` đạt `100%` `200 OK`. | Đề xuất `max_pages = 3` cho `1789` (quét 100% danh mục) và `max_pages = 25` (`1.000` SP) cho `1815, 1520, 1846, 1883`; giữ `requests_per_second <= 2.0`. Kiểm tra thêm cờ `text_deal` / `badges_new` cho `is_flash_deal`. |

## 4. Mapping sang Canonical Data Contract (`tiki_listing.v1`)

| Trường Contract (`tiki_listing.v1`) | Nguồn JSON API | Kiểu đích (Parquet / BQ) | Ghi chú thực tế |
| ----- | ----- | ----- | ----- |
| `product_id` | `item.id` | `INT64` | Bắt buộc (`missing_id` ➔ DLQ) |
| `seller_product_id` | `item.seller_product_id` | `INT64` | Khác `id` ở `100%` mẫu (`40/40`) |
| `sku` | `item.sku` | `STRING` | Nullable |
| `master_product_sku` | *(không có trực tiếp trên listing)* | `STRING` | Để `NULL` nếu API không trả |
| `name` | `item.name` | `STRING` | Tên sản phẩm |
| `brand_name` | `item.brand_name` | `STRING` | Dùng cho BigQuery `CLUSTER BY` |
| `category_id` | tham số crawl `category` | `STRING` | Dùng cho BigQuery `CLUSTER BY` |
| `primary_category_path` | `item.primary_category_path` | `STRING` | Chuỗi ID danh mục phân cấp |
| `price` | `item.price` | `INT64` | Giá bán thực tế (VND), `>= 0` |
| `original_price` | `item.original_price` | `INT64` | Giá gốc tham chiếu (`list_price = 0` ở `100%`) |
| `discount_rate` | `item.discount_rate` | `INT64` | Kiểm tra trong `[0, 100]` |
| `is_flash_deal` | `badges_new` (`code` liên quan deal) | `BOOL` | Mặc định `FALSE` nếu không có badge deal |
| `quantity_sold_value` | `item.quantity_sold.value` | `INT64` | Nullable (khi `quantity_sold` là `null`) |
| `rating_average` | `item.rating_average` | `FLOAT64` | Kiểm tra trong `[0, 5]` |
| `review_count` | `item.review_count` | `INT64` | Số đánh giá |
| `availability` | `item.availability` | `INT64` / `BOOL` | Tình trạng còn hàng |
| `position` | thứ tự vị trí trang + `impression_info[0].metadata.position` | `INT64` | Thứ hạng trong `sort_mode` |
| `is_ad` | `bool(item.advertisement)` hoặc `impression_info[0].metadata.is_ad == 1` | `BOOL` | Thực測 `0%` trên API công khai hiện tại |
| `seller_id` | `item.seller_id` | `INT64` | `1` = Tiki Trading |
| `seller_type` | `item.seller_type` | `STRING` | Hiện `NULL` `100%` trên API listing |
| `tiki_verified` | `impression_info[0].metadata.tiki_verified` | `BOOL` | Dùng thay cho `seller_type` để suy ra `seller_group` |
| `origin` | `item.origin` | `STRING` | Nullable (`None` ở mẫu) |
| `sort_mode` | tham số crawl `sort` | `STRING` | Đề xuất `top_seller` |
| `crawled_at` | thời điểm crawler nhận HTTP 200 (UTC) | `TIMESTAMP` | UTC |
| `snapshot_date` | `DATE(crawled_at, "Asia/Ho_Chi_Minh")` | `DATE` | Cột `PARTITION BY` (R8) |
| `run_slot` | tham số CLI/DAG (`0830`, `1230`, ..., `daily`) | `STRING` | Khung giờ chạy |
| `request_id` | `impression_info[0].metadata.request_id` | `STRING` | Nullable |
| `price_promo_hash` | SHA-256 tính từ giá & khuyến mãi | `STRING` | Dùng cho SCD2 / biến động giá |
