# ADR-004 — Giả định & Xử lý dữ liệu thực tế từ Tiki Public Listing API

- Trạng thái: Accepted *(đã được chủ dự án duyệt ở Task 2.1)*
- Ngày: 2026-12-01

## Bối cảnh
Trước khi viết Pydantic Data Contract (`Task 2.2`) và Async Crawler (`Task 2.3`), quy tắc **R1** yêu cầu xác minh mọi giả định về API Tiki bằng dữ liệu thật trên đủ 5 danh mục (`1815`, `1520`, `1789`, `1846`, `1883`) để tránh xây pipeline trên những trường luôn `null` hoặc sai lệch nghiệp vụ.

## Các phương án (>= 2, ưu/nhược)
1. **Phương án A — Giữ nguyên giả định ban đầu (`sort=default` cho Hot, `seller_type='OFFICIAL_STORE'`):**
   - *Ưu điểm:* Không phải sửa mô tả cũ trong backlog.
   - *Nhược điểm:* `seller_type` thực tế là **`null` 100%** (`1.184/1.184` dòng) khiến cột `Official Store` bị rỗng hoàn toàn; `is_ad = 1` ở `sort=default` cũng bằng **`0%`** nên giữ `default` không giúp thu thập được Ads mà còn làm giảm độ phủ `quantity_sold` ở một số danh mục (như `1846`: `87.5%` vs `98.3%`).
2. **Phương án B — Điều chỉnh theo thực tế đo được (`original_price`, `tiki_verified`, `sort=top_seller`, `max_pages` phân tầng, ghi nhận thiên lệch `DROPPED_OUT_OF_TOP_N`):**
   - *Ưu điểm:* Phản ánh trung thực dữ liệu API thật; giữ độ phủ `quantity_sold` tối đa; tránh tốn công chạy crawler sâu vô ích với giới hạn `max_pages = 25` (`1.000` SP) cho các danh mục lớn và `3` (`112` SP, 100%) cho `1789`.
   - *Nhược điểm:* Nếu P3 (`is_ad = 1`) tiếp tục bằng `0%` sau 7–14 ngày tích lũy, sẽ cần thu hẹp hoặc loại bỏ P3 tại Data Gate (Task 4.0).

## Bằng chứng (số đo / khảo sát thực tế)
Từ `scripts/explore_api.py` (`2026-12-01`, `1.184` bản ghi trên 5 danh mục):
- `list_price == 0`: **`100.0%`** trên cả 5 danh mục ➔ bắt buộc dùng `original_price`.
- `seller_type`: **`None` (`100.0%`)**; `seller`: **`None` (`100.0%`)**. Ngược lại `seller_id = 1` là Tiki Trading, và `impression_info[0].metadata.tiki_verified` có giá trị `{0, 1}` (trong `page_001.json`: `14/40` là `seller_id = 1`, `7/40` là `seller_id != 1 & tiki_verified = 1`, `19/40` còn lại là `Marketplace`).
- `is_ad = 1`: **`0 / 1.184` (`0%`)** ở cả `sort=default` và `sort=top_seller`.
- `quantity_sold != null`: `1520` (`100%`), `1883` (`99.2%`), `1815` (`95–97.5%`), `1846` (`87.5–98.3%`), `1789` (`29.5–34.8%`).
- `delivery_zone` HCM vs HN trên `1789`: `40/40` trùng ID, **`0`** khác biệt về `price`/`availability`.
- `User-Agent: Mozilla/5.0` cho `30/30` HTTP `200 OK`; chuỗi Chrome UA dài bị `Byte-nginx` trả `403`.

## Quyết định & Hệ quả
- **Chọn Phương án B:**
  1. Dùng `original_price` làm giá niêm yết tham chiếu.
  2. Định nghĩa `seller_group` dựa trên `seller_id = 1` (`Tiki Trading`), `tiki_verified = 1` (`Verified Store`), còn lại (`Marketplace`) thay cho `seller_type` bị `null`. Khi trích xuất `tiki_verified` từ `impression_info[0].metadata`, parser bắt buộc kiểm tra an toàn trường hợp `impression_info` là `null` hoặc danh sách rỗng `[]`.
  3. Cố định `delivery_zone` HCM trong `config/categories.yaml`; dùng `sort=top_seller` với `max_pages = 25` cho `1815, 1520, 1846, 1883` và `max_pages = 3` cho `1789`.
  4. **Header HTTP chuẩn cho Crawler:** Dùng `User-Agent: Mozilla/5.0` kết hợp `Accept: application/json` (tránh chuỗi Chrome desktop UA dài gây lỗi `403` từ `Byte-nginx` của Tiki).
  5. **Thiên lệch chọn mẫu (`DROPPED_OUT_OF_TOP_N`):** Với 4 danh mục bị cắt ở Top `1.000` sản phẩm (`25 × 40`), một SKU biến mất khỏi snapshot ngày hôm sau có thể chỉ do rớt hạng ngoài Top 1.000 chứ không đồng nghĩa ngừng bán. `dim_product` (SCD2) bắt buộc gắn trạng thái `DROPPED_OUT_OF_TOP_N` thay vì giả định `OUT_OF_STOCK`.

## Điều kiện xem xét lại
- Nếu Tiki thay đổi API trả về `seller_type` khác `null` hoặc bắt đầu trả `is_ad = 1` ở một `sort_mode` khác khi kiểm tra tại Data Gate (Task 4.0).
- Nếu chủ dự án muốn thay đổi `max_pages` (ví dụ tăng lên `50` pages = `2.000` SP/danh mục) để đổi lấy độ phủ rộng hơn.
