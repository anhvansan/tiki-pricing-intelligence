"""Discord Webhook client, BigQuery alert evaluator, and CLI entrypoint."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from google.cloud import bigquery
from pydantic import SecretStr
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.alerting.rules import (
    AlertConfig,
    AlertEvent,
    build_daily_summary_alert,
    evaluate_crawl_health,
    evaluate_fake_promos,
    evaluate_pricing_anomalies,
    format_discord_embed,
    load_alert_config,
)
from src.alerting.state import AlertStateStore
from src.common.config import get_settings
from src.crawler.parser import VN_TIMEZONE, resolve_data_root
from src.loader.gcs_uploader import resolve_credentials_path


class DiscordRetryableError(RuntimeError):
    """Transient HTTP 429/5xx error from Discord Webhook API."""


class DiscordWebhookClient:
    """Sends colored Discord Embeds via Webhook URL without ever logging secrets (R6)."""

    def __init__(
        self,
        webhook_url: SecretStr | None,
        *,
        dry_run: bool = True,
        timeout_sec: float = 10.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._webhook_url = webhook_url
        self.dry_run = dry_run
        self.timeout_sec = timeout_sec
        self._client = http_client

    def _has_webhook(self) -> bool:
        return self._webhook_url is not None and bool(self._webhook_url.get_secret_value().strip())

    def send_event(self, event: AlertEvent, *, now_utc: datetime | None = None) -> bool:
        """Send a single `AlertEvent` as a Discord Embed (or print summary in dry-run mode)."""
        payload = format_discord_embed(event, now_utc=now_utc)
        if self.dry_run or not self._has_webhook():
            mode = "DRY-RUN" if self.dry_run else "NO-WEBHOOK"
            print(
                f"[alert:{mode}] severity={event.severity} type={event.alert_type} "
                f"key={event.dedup_key} title={event.title}"
            )
            return True

        assert self._webhook_url is not None
        url = self._webhook_url.get_secret_value().strip()
        self._post_with_retry(url, payload)
        return True

    @retry(
        retry=retry_if_exception_type((DiscordRetryableError, httpx.RequestError)),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=8),
        reraise=True,
    )
    def _post_with_retry(self, url: str, payload: dict[str, Any]) -> None:
        if self._client is not None:
            resp = self._client.post(url, json=payload, timeout=self.timeout_sec)
        else:
            with httpx.Client(timeout=self.timeout_sec) as client:
                resp = client.post(url, json=payload)

        if resp.status_code in (429, 500, 502, 503, 504):
            raise DiscordRetryableError(f"Transient Discord status={resp.status_code}")
        if resp.status_code >= 400:
            raise RuntimeError(f"Discord webhook rejected payload with status={resp.status_code}")


def _query_rows(
    bq_client: bigquery.Client,
    sql: str,
    params: list[bigquery.ScalarQueryParameter],
    location: str,
) -> list[dict[str, Any]]:
    cfg = bigquery.QueryJobConfig(query_parameters=params)
    rows = bq_client.query(sql, job_config=cfg, location=location).result()
    return [dict(row) for row in rows]


def resolve_latest_snapshot_date(
    bq_client: bigquery.Client,
    *,
    project_id: str,
    marts_dataset: str,
    location: str,
) -> str:
    """Query the latest `snapshot_date` available in `mart_crawl_health`."""
    sql = (
        "SELECT CAST(MAX(snapshot_date) AS STRING) AS latest_date "
        f"FROM `{project_id}.{marts_dataset}.mart_crawl_health`"
    )
    rows = _query_rows(bq_client, sql, [], location)
    if rows and rows[0].get("latest_date"):
        return str(rows[0]["latest_date"])
    return datetime.now(UTC).astimezone(VN_TIMEZONE).date().isoformat()


def fetch_marts_alert_data(
    bq_client: bigquery.Client,
    *,
    project_id: str,
    marts_dataset: str,
    snapshot_date: str,
    location: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch crawl health, pricing anomalies, and fake promos for `snapshot_date`."""
    date_param = [bigquery.ScalarQueryParameter("snapshot_date", "DATE", snapshot_date)]

    crawl_sql = (
        "SELECT category_id, category_name, CAST(snapshot_date AS STRING) AS snapshot_date, "
        "total_runs, successful_runs, avg_coverage_rate, min_coverage_rate, "
        "total_items_collected, total_rejected_records, dlq_rate, total_schema_drifts "
        f"FROM `{project_id}.{marts_dataset}.mart_crawl_health` "
        "WHERE snapshot_date = @snapshot_date"
    )
    anomaly_sql = (
        "SELECT product_id, name, category_id, seller_group, "
        "CAST(snapshot_date AS STRING) AS snapshot_date, "
        "price, price_mean_30d, price_zscore_30d, is_pricing_error_anomaly "
        f"FROM `{project_id}.{marts_dataset}.fct_product_daily` "
        "WHERE snapshot_date = @snapshot_date AND is_pricing_error_anomaly = TRUE"
    )
    fake_promo_sql = (
        "SELECT product_id, name, category_id, "
        "CAST(snapshot_date AS STRING) AS snapshot_date, "
        "price, original_price, discount_depth, reference_price_30d, is_fake_promo "
        f"FROM `{project_id}.{marts_dataset}.mart_promo_quality` "
        "WHERE snapshot_date = @snapshot_date AND is_fake_promo = TRUE"
    )

    crawl_rows = _query_rows(bq_client, crawl_sql, date_param, location)
    anomaly_rows = _query_rows(bq_client, anomaly_sql, date_param, location)
    fake_promo_rows = _query_rows(bq_client, fake_promo_sql, date_param, location)
    return crawl_rows, anomaly_rows, fake_promo_rows


def dispatch_alerts(
    *,
    snapshot_date: str,
    crawl_rows: Sequence[dict[str, Any]],
    anomaly_rows: Sequence[dict[str, Any]],
    fake_promo_rows: Sequence[dict[str, Any]],
    alert_cfg: AlertConfig,
    state_store: AlertStateStore,
    client: DiscordWebhookClient,
    now_utc: datetime | None = None,
) -> dict[str, int]:
    """Evaluate all alert rules, suppress duplicates/cooldowns, and send Discord Embeds."""
    candidates: list[AlertEvent] = []
    candidates.extend(evaluate_crawl_health(crawl_rows, alert_cfg))
    candidates.extend(evaluate_pricing_anomalies(anomaly_rows, alert_cfg))
    candidates.extend(evaluate_fake_promos(fake_promo_rows, alert_cfg))
    candidates.append(
        build_daily_summary_alert(
            snapshot_date=snapshot_date,
            crawl_rows=crawl_rows,
            anomaly_count=len(anomaly_rows),
            fake_promo_count=len(fake_promo_rows),
        )
    )

    sent_count = 0
    suppressed_count = 0
    for event in candidates:
        if not state_store.should_send(
            event,
            now_utc=now_utc,
            cooldown_hours=alert_cfg.cooldown_hours,
        ):
            suppressed_count += 1
            continue
        client.send_event(event, now_utc=now_utc)
        state_store.mark_sent(event, now_utc=now_utc)
        sent_count += 1

    if sent_count > 0:
        state_store.save()

    return {
        "evaluated": len(candidates),
        "sent": sent_count,
        "suppressed": suppressed_count,
    }


def run_alerts(
    *,
    snapshot_date: str | None = None,
    dry_run: bool | None = None,
    data_root: Path | None = None,
    config_dir: Path | None = None,
    bq_client: bigquery.Client | None = None,
    webhook_client: DiscordWebhookClient | None = None,
) -> dict[str, int]:
    """End-to-end alert runner querying BigQuery marts and dispatching to Discord Webhook."""
    settings = get_settings()
    alert_cfg = load_alert_config(config_dir=config_dir)
    root = data_root or resolve_data_root(settings.data_root)
    state_store = AlertStateStore(root / "ops" / "alert_state.json")

    active_bq = bq_client
    if active_bq is None:
        cred_path = resolve_credentials_path(settings.google_application_credentials)
        if cred_path.exists():
            active_bq = bigquery.Client.from_service_account_json(
                str(cred_path),
                project=settings.gcp_project_id,
                location=settings.bq_location,
            )
        else:
            active_bq = bigquery.Client(
                project=settings.gcp_project_id,
                location=settings.bq_location,
            )

    marts_dataset = settings.bq_datasets["marts"]
    target_date = snapshot_date or resolve_latest_snapshot_date(
        active_bq,
        project_id=settings.gcp_project_id,
        marts_dataset=marts_dataset,
        location=settings.bq_location,
    )
    crawl_rows, anomaly_rows, fake_promo_rows = fetch_marts_alert_data(
        active_bq,
        project_id=settings.gcp_project_id,
        marts_dataset=marts_dataset,
        snapshot_date=target_date,
        location=settings.bq_location,
    )

    use_dry_run = settings.alert_dry_run if dry_run is None else dry_run
    active_client = webhook_client or DiscordWebhookClient(
        settings.discord_webhook_url,
        dry_run=use_dry_run,
    )

    summary = dispatch_alerts(
        snapshot_date=target_date,
        crawl_rows=crawl_rows,
        anomaly_rows=anomaly_rows,
        fake_promo_rows=fake_promo_rows,
        alert_cfg=alert_cfg,
        state_store=state_store,
        client=active_client,
    )
    print(
        f"[alert] date={target_date} evaluated={summary['evaluated']} "
        f"sent={summary['sent']} suppressed={summary['suppressed']}"
    )
    return summary


def send_test_webhook_message(*, dry_run: bool = False) -> bool:
    """Send a single verification Embed to the configured `DISCORD_WEBHOOK_URL`."""
    settings = get_settings()
    today_vn = datetime.now(UTC).astimezone(VN_TIMEZONE).date().isoformat()
    test_event = AlertEvent(
        alert_type="webhook_verification",
        entity_id="system",
        snapshot_date=today_vn,
        severity="info",
        title="[TEST] Tiki Pricing Sentinel — Kết nối Discord Webhook thành công",
        description=(
            "Tin nhắn kiểm thử từ **Task 5.2** (`tiki-pricing-intelligence`). "
            "Hệ thống sẵn sàng gửi cảnh báo sức khỏe crawler, bất thường giá (`Z < -2.5`) "
            "và tổng hợp giảm giá ảo."
        ),
        fields=[
            {"name": "Environment", "value": settings.bq_dataset_prefix, "inline": True},
            {"name": "Snapshot Date", "value": today_vn, "inline": True},
            {
                "name": "Severity Colors",
                "value": "Red=Critical | Yellow=Warning | Green=Info",
                "inline": False,
            },
        ],
    )
    client = DiscordWebhookClient(settings.discord_webhook_url, dry_run=dry_run)
    return client.send_event(test_event)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI args for `python -m src.alerting.discord`."""
    parser = argparse.ArgumentParser(description="Run Tiki Discord Webhook alerting")
    parser.add_argument("--date", default=None, help="Target snapshot_date (YYYY-MM-DD)")
    parser.add_argument(
        "--test-message",
        action="store_true",
        help="Send a single verification Embed instead of querying BigQuery",
    )
    parser.add_argument(
        "--send-real",
        action="store_true",
        help="Force real Discord HTTP POST even if ALERT_DRY_RUN=true in .env",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Force dry-run console output without sending HTTP requests",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(argv)
    if args.test_message:
        dry_run = True if args.dry_run else not args.send_real and get_settings().alert_dry_run
        send_test_webhook_message(dry_run=dry_run)
        print(f"[alert:test] sent=True dry_run={dry_run}")
        return 0

    dry_run_override: bool | None = None
    if args.dry_run:
        dry_run_override = True
    elif args.send_real:
        dry_run_override = False

    run_alerts(snapshot_date=args.date, dry_run=dry_run_override)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
