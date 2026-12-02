# ADR-008 — Thiết kế Hệ thống Cảnh báo Discord Webhook & Cơ chế Chống Spam

- Trạng thái: Accepted
- Ngày: 2026-12-02

## Bối cảnh
Hệ thống cần thông báo kịp thời 3 nhóm sự kiện cho Data/Analytics Engineer (Task 5.2):
1. **Sức khỏe hệ thống (`critical` — Đỏ):** `circuit_breaker_tripped`, `coverage_rate < 0.90`, `dlq_rate > 0.02`, hoặc `schema_drift_count > 0`.
2. **Bất thường giá (`warning` — Vàng):** `is_pricing_error_anomaly = TRUE` (`price_zscore_30d < -2.5`), nghi lỗi nhập giá.
3. **Tổng hợp giảm giá ảo & Báo cáo ngày (`warning` — Vàng / `info` — Xanh):** Top `is_fake_promo` trong ngày và bản tin tóm tắt pipeline.

Nếu chạy lại DAG nhiều lần trong cùng một ngày (`tiki_transform_daily`), việc gửi lặp lại cùng cảnh báo sẽ gây nhiễu kênh Discord.

## Các phương án
1. **Phương án A — Gửi thẳng mỗi lần DAG chạy, không lưu trạng thái:**
   - *Ưu điểm:* Đơn giản.
   - *Nhược điểm:* Gây spam Discord nếu operator trigger lại DAG 2–3 lần trong ngày.
2. **Phương án B — Discord Webhook + Embed phân màu + State JSON chống spam theo `(alert_type, entity_id, snapshot_date)` và cooldown 6h:**
   - *Ưu điểm:* Hoàn toàn miễn phí, không cần bot token phức tạp; `SecretStr` ẩn tuyệt đối `DISCORD_WEBHOOK_URL` khỏi log (R6); ghi nguyên tử `alert_state.json` vào `${DATA_ROOT}/ops/` giúp chống trùng trong cùng ngày và chặn lặp lại trong cửa sổ cooldown.
   - *Nhược điểm:* Chạy đơn máy (1 node Airflow `LocalExecutor`); nếu mở rộng multi-worker trong tương lai cần chuyển state sang Postgres/Redis.

## Quyết định
Chọn **Phương án B**:
- Đóng gói luật đánh giá và dựng **Discord Embed** (`0xE74C3C` Đỏ, `0xF39C12` Vàng, `0x2ECC71` Xanh) ở hàm thuần `src/alerting/rules.py`.
- Lưu trạng thái tại `${DATA_ROOT}/ops/alert_state.json` qua `AlertStateStore` (`src/alerting/state.py`), ghi đè an toàn bằng file `.tmp` + `replace()`.
- Gửi qua `httpx.Client` với `tenacity` retry cho HTTP `429`/`5xx`, hỗ trợ `ALERT_DRY_RUN` và `--test-message` (`src/alerting/discord.py`), và gắn vào cuối `tiki_transform_daily` sau `dbt_build_mvp`.
