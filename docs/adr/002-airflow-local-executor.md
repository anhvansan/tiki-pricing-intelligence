# ADR-002 — Chọn Airflow `LocalExecutor` + tách `/opt/dbt_venv` trên Docker (WSL2)

- Trạng thái: Accepted
- Ngày: 2026-12-01

## Bối cảnh
Hệ thống cần điều phối các DAG thu thập dữ liệu (`hot` 4 lần/ngày, `daily` 1 lần/ngày) và transform (`dbt snapshot`, `dbt build`, `scikit-learn` clustering) trên máy cá nhân **16GB RAM** chạy Docker Engine trong Ubuntu WSL2 (giới hạn WSL2 ~8GB). Nếu chọn kiến trúc quá nặng (Celery + Redis + nhiều worker) hoặc cài chung `dbt-bigquery` vào môi trường Python của `apache-airflow`, stack sẽ vừa ngốn RAM vừa dễ xung đột phụ thuộc (`protobuf`, `pydantic`, `packaging`).

## Các phương án (>= 2, ưu/nhược)
1. **Phương án A — `SequentialExecutor` + SQLite, cài chung `dbt-bigquery`:**
   - *Ưu điểm:* Ít container nhất.
   - *Nhược điểm:* Không chạy song song được các task; SQLite hay bị khóa DB; xung đột dependency giữa `apache-airflow==2.10.4` và `dbt-bigquery` (`protobuf`/`pydantic`).
2. **Phương án B — `CeleryExecutor` + Redis + Flower + nhiều Worker:**
   - *Ưu điểm:* Scale ngang nhiều node tốt cho cụm lớn.
   - *Nhược điểm:* Tốn thêm container Redis + Worker (> 3–4 GB RAM), phức tạp hóa không cần thiết cho 5 danh mục Tiki trên máy cá nhân.
3. **Phương án C — `LocalExecutor` + PostgreSQL 16 (`ext4` named volume) + tách `/opt/dbt_venv`:**
   - *Ưu điểm:* Chạy song song (`AIRFLOW__CORE__PARALLELISM=4`) ngay trong tiến trình Scheduler; không cần Redis/Worker phụ; `/opt/dbt_venv` cô lập hoàn toàn `dbt-bigquery` khỏi thư viện của Airflow và `scikit-learn`; vừa vặn ngân sách RAM (< 3.0 GB).
   - *Nhược điểm:* Chỉ scale trên 1 máy (đủ dùng cho phạm vi dự án).

## Bằng chứng (số đo / khảo sát thực tế)
- Đo `docker stats --no-stream` sau khi dựng stack ở Task 1.3:
  - `postgres` (`postgres:16.6-alpine`): `73.14 MiB / 384 MiB` (`19.05%`)
  - `airflow-webserver` (`--workers 2`): `757.5 MiB / 1 GiB` (`73.97%`)
  - `airflow-scheduler` (`LocalExecutor`): `482.9 MiB / 1.5 GiB` (`31.44%`)
  - **Tổng RAM nhóm `core`:** **`1,313.54 MiB` (~`1.28 GiB`)**, thấp hơn nhiều so với trần `3.0 GB`.
- `/opt/dbt_venv/bin/dbt --version` chạy thành công (`dbt-core 1.12.7`, `dbt-bigquery 1.9.0`) mà không ảnh hưởng Python hệ thống của Airflow.

## Quyết định & Hệ quả
- **Chọn Phương án C:** Dùng `LocalExecutor` kết hợp PostgreSQL `16.6-alpine` (dùng named volume `postgres_data` trên `ext4` WSL2) và cài `dbt-bigquery==1.9.0` vào virtualenv riêng `/opt/dbt_venv`.
- Các DAG `dbt` sẽ gọi `/opt/dbt_venv/bin/dbt ...` qua `BashOperator`.
- Toàn bộ service nhóm `core` đều đặt `mem_limit` (`postgres: 384m`, `webserver: 1024m`, `scheduler: 1536m`) và log rotation (`max-size: "10m"`, `max-file: "3"`).

## Điều kiện xem xét lại
- Nếu số lượng danh mục tăng lên hàng trăm hoặc cần phân tán task sang nhiều máy worker riêng biệt ➔ cân nhắc chuyển sang `CeleryExecutor` hoặc Cloud Composer / KubernetesExecutor.
