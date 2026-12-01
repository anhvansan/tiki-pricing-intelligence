# Baseline Tài nguyên — Ubuntu WSL2 (Ổ D) & Docker Stack (`core`)

- Ngày đo: `2026-12-01`
- Công cụ đo: `make disk-report` (`scripts/disk_report.sh`)

## 1. Dung lượng ổ đĩa (WSL2 `ext4`, Ổ C, Ổ D)

| Mount | Filesystem | Tổng | Đã dùng | Còn trống | Tỷ lệ dùng |
| ----- | ----- | ----- | ----- | ----- | ----- |
| `/` (WSL2 `ext4`) | `/dev/sdd` | `1007G` | `31G` | `925G` | `4%` |
| `/mnt/c` | `C:\` | `150G` | `134G` | `17G` | `90%` |
| `/mnt/d` | `D:\` | `88G` | `77G` | `11G` | `89%` |

- Thư mục `${DATA_ROOT}` (`/mnt/d/docker_data/tiki_intel`): `4.0K` (`logs`: `4.0K`, `raw`: `0`, `processed`: `0`).

## 2. Docker System Disk Usage

| Loại | Total | Active | Size | Reclaimable |
| ----- | ----- | ----- | ----- | ----- |
| Images | `20` | `7` | `18.92GB` | `7.344GB (38%)` |
| Containers | `9` | `3` | `288.2MB` | `80.1MB (27%)` |
| Local Volumes | `16` | `9` | `3.073GB` | `1.437GB (46%)` |
| Build Cache | `118` | `0` | `14.88GB` | `2.361GB` |

## 3. RAM các container nhóm `core` (Idle)

| Container | CPU % | RAM đang dùng / Giới hạn | % Limit |
| ----- | ----- | ----- | ----- |
| `tiki-pricing-intelligence-airflow-scheduler-1` | `2.07%` | `367.2MiB / 1.5GiB` | `23.91%` |
| `tiki-pricing-intelligence-airflow-webserver-1` | `6.09%` | `720.2MiB / 1GiB` | `70.33%` |
| `tiki-pricing-intelligence-postgres-1` | `1.16%` | `53.23MiB / 384MiB` | `13.86%` |
| **Tổng nhóm `core`** | — | **`1,140.63 MiB` (`≈ 1.11 GiB`)** | Đạt SLO (`<= 3.0 GB`) |

## 4. Cấu hình `.wslconfig` & Khuyến nghị
- Trạng thái hiện tại: `No .wslconfig found` tại `C:\Users\OS\.wslconfig`.
- Lưu ý: Ổ `D:\` hiện còn trống `11G` (89% used), nên giữ `C:\Users\OS\.wslconfig` với `memory=8GB`, `processors=4`, và `[experimental] sparseVhd=true` (kèm chạy `docker builder prune` định kỳ khi cần thu hồi bớt `Build Cache` `14.88GB` / `7.344GB` image thừa).
