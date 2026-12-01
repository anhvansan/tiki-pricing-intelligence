# ADR-003 — Chiến lược lưu trữ Docker trong Ubuntu WSL2 (Ổ D): Named Volume (`ext4`) vs Bind Mount

- Trạng thái: Accepted
- Ngày: 2026-12-01

## Bối cảnh
Dự án chạy Docker Engine trực tiếp bên trong Ubuntu WSL2 (toàn bộ distro WSL2 đặt trên ổ D) trên máy Windows 16GB RAM. Nếu cấu hình sai vị trí lưu trữ, dữ liệu PostgreSQL metadata, Airflow logs hoặc Docker image có thể: (1) làm phình dung lượng ổ C hệ thống, hoặc (2) gặp lỗi phân quyền `chmod`/`initdb` và chậm I/O khi bind mount trực tiếp database ra hệ thống file NTFS (`/mnt/d`).

## Các phương án (>= 2, ưu/nhược)
1. **Phương án A — Bind mount toàn bộ (cả `postgres_data` lẫn `logs`/`raw`) ra `/mnt/d/...` (NTFS):**
   - *Ưu điểm:* Dễ mở toàn bộ file bằng Windows Explorer.
   - *Nhược điểm:* PostgreSQL thường lỗi phân quyền `chmod`/`chown` khi chạy `initdb` trên mount NTFS (9P protocol), tốc độ truy xuất transaction chậm hơn đáng kể so với `ext4` gốc.
2. **Phương án B — Hybrid (`ext4` Named Volume cho Postgres + Bind Mount `${DATA_ROOT}` trên ổ D cho Raw/Parquet/Logs):**
   - *Ưu điểm:* `postgres_data` chạy trên hệ thống file Linux `ext4` gốc bên trong WSL2 (đã chuyển sang ổ D), cho tốc độ I/O cao và không bao giờ lỗi quyền POSIX; các file dữ liệu phân tích (`raw/`, `processed/`, `logs/`) lưu ở `${DATA_ROOT}` trên ổ D để dễ kiểm tra và tách khỏi ổ C; giữ `.wslconfig` (`memory=8GB`, `processors=4`, `sparseVhd=true`) để kiểm soát RAM và tự thu hồi dung lượng đĩa ảo.
   - *Nhược điểm:* Cần kiểm tra định kỳ qua `make disk-report` trước/sau mỗi Epic để đảm bảo ổ C không tăng bất thường.

## Bằng chứng (số đo / khảo sát thực tế)
- Khảo sát môi trường Ubuntu WSL2 trước Task 1.4 cho thấy:
  - Root `ext4` (`/`) có `927 GB` trống, bộ nhớ WSL2 được giới hạn ở `~7.8 GB` (`free -m`).
  - Stack Airflow + Postgres (Task 1.3) tiêu thụ tổng cộng `~1.28 GiB` RAM và PostgreSQL khởi tạo thành công ngay lần đầu trên named volume `postgres_data`.

## Quyết định & Hệ quả
- **Chọn Phương án B:**
  1. PostgreSQL dùng **Docker named volume** (`postgres_data:/var/lib/postgresql/data`) trên `ext4` WSL2.
  2. Dữ liệu tạm (`raw`, `processed`, `logs`, SQLite alert state) lưu ở `${DATA_ROOT}` trên ổ D.
  3. Chuẩn hóa script [disk_report.sh](file:///d:/tiki-pricing-intelligence/scripts/disk_report.sh) (`make disk-report`) để đo baseline và theo dõi trước/sau mỗi Epic theo quy tắc R5.
  4. Ép line ending `LF` cho mọi file `*.sh` qua `.gitattributes` để tránh lỗi `\r` khi chạy trong WSL2/container.

## Điều kiện xem xét lại
- Nếu chuyển máy phát triển sang Linux native hoàn toàn (không qua WSL2/NTFS), có thể giữ nguyên named volume cho Postgres và trỏ `DATA_ROOT` sang thư mục local chuẩn trên `ext4`.
