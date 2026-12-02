"""Offline unit tests for Discord Webhook alerting rules, Embed formatting, and anti-spam."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from src.alerting.discord import DiscordWebhookClient, dispatch_alerts
from src.alerting.rules import (
    COLOR_CRITICAL,
    COLOR_INFO,
    COLOR_WARNING,
    AlertConfig,
    evaluate_crawl_health,
    evaluate_fake_promos,
    evaluate_pricing_anomalies,
    format_discord_embed,
    load_alert_config,
)
from src.alerting.state import AlertStateStore


def test_load_alert_config_from_repo() -> None:
    cfg = load_alert_config()
    assert cfg.low_coverage_rate == pytest.approx(0.90)
    assert cfg.high_dlq_rate == pytest.approx(0.02)
    assert cfg.schema_drift_count == 0
    assert cfg.pricing_error_zscore == pytest.approx(-2.5)
    assert cfg.cooldown_hours == 6


def test_evaluate_three_alert_groups_and_embed_colors() -> None:
    cfg = AlertConfig()
    crawl_rows = [
        {
            "category_id": "1815",
            "category_name": "Thiết Bị Số",
            "snapshot_date": "2026-12-02",
            "total_runs": 4,
            "successful_runs": 3,
            "avg_coverage_rate": 0.85,
            "min_coverage_rate": 0.72,
            "total_items_collected": 2800,
            "total_rejected_records": 90,
            "dlq_rate": 0.031,
            "total_schema_drifts": 2,
        }
    ]
    anomaly_rows = [
        {
            "product_id": 123456,
            "name": "Tai nghe Bluetooth XYZ",
            "category_id": "1815",
            "seller_group": "Marketplace",
            "snapshot_date": "2026-12-02",
            "price": 50000,
            "price_mean_30d": 500000.0,
            "price_zscore_30d": -4.2,
            "is_pricing_error_anomaly": True,
        }
    ]
    fake_promo_rows = [
        {
            "product_id": 789012,
            "name": "Kem dưỡng da ABC",
            "category_id": "1520",
            "snapshot_date": "2026-12-02",
            "price": 980000,
            "original_price": 1400000,
            "discount_depth": 0.30,
            "reference_price_30d": 1000000.0,
            "is_fake_promo": True,
        }
    ]

    sys_alerts = evaluate_crawl_health(crawl_rows, cfg)
    assert {a.alert_type for a in sys_alerts} == {
        "circuit_breaker_or_crawl_failure",
        "low_coverage",
        "high_dlq",
        "schema_drift",
    }
    for alert in sys_alerts:
        payload = format_discord_embed(alert)
        assert payload["embeds"][0]["color"] == COLOR_CRITICAL

    price_alerts = evaluate_pricing_anomalies(anomaly_rows, cfg)
    assert len(price_alerts) == 1
    assert format_discord_embed(price_alerts[0])["embeds"][0]["color"] == COLOR_WARNING

    promo_alerts = evaluate_fake_promos(fake_promo_rows, cfg)
    assert len(promo_alerts) == 1
    promo_payload = format_discord_embed(promo_alerts[0])
    assert promo_payload["embeds"][0]["color"] == COLOR_WARNING
    assert "789012" in promo_payload["embeds"][0]["description"]


def test_anti_spam_10_consecutive_triggers_sends_exactly_once(tmp_path: Path) -> None:
    sent_payloads: list[dict[str, Any]] = []
    secret_url = "https://discord.com/api/webhooks/111111/very-secret-token"

    def _handler(request: httpx.Request) -> httpx.Response:
        sent_payloads.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(204)

    mock_http = httpx.Client(transport=httpx.MockTransport(_handler))
    client = DiscordWebhookClient(
        SecretStr(secret_url),
        dry_run=False,
        http_client=mock_http,
    )
    state_store = AlertStateStore(tmp_path / "ops" / "alert_state.json")
    cfg = AlertConfig(cooldown_hours=6)
    base_time = datetime(2026, 12, 2, 2, 15, tzinfo=UTC)

    crawl_rows = [
        {
            "category_id": "1815",
            "category_name": "Thiết Bị Số",
            "snapshot_date": "2026-12-02",
            "total_runs": 1,
            "successful_runs": 1,
            "avg_coverage_rate": 0.99,
            "min_coverage_rate": 0.99,
            "total_items_collected": 1000,
            "total_rejected_records": 0,
            "dlq_rate": 0.0,
            "total_schema_drifts": 0,
        }
    ]
    anomaly_rows = [
        {
            "product_id": 999,
            "name": "Chuột không dây",
            "category_id": "1815",
            "seller_group": "Tiki Trading",
            "snapshot_date": "2026-12-02",
            "price": 100000,
            "price_mean_30d": 500000.0,
            "price_zscore_30d": -3.5,
            "is_pricing_error_anomaly": True,
        }
    ]

    first_summary = dispatch_alerts(
        snapshot_date="2026-12-02",
        crawl_rows=crawl_rows,
        anomaly_rows=anomaly_rows,
        fake_promo_rows=[],
        alert_cfg=cfg,
        state_store=state_store,
        client=client,
        now_utc=base_time,
    )
    # 1 pricing anomaly (Yellow) + 1 daily summary (Green) = 2 messages on first run
    assert first_summary == {"evaluated": 2, "sent": 2, "suppressed": 0}
    assert len(sent_payloads) == 2
    assert sent_payloads[0]["embeds"][0]["color"] == COLOR_WARNING
    assert sent_payloads[1]["embeds"][0]["color"] == COLOR_INFO

    # Trigger 9 more times (total 10 consecutive triggers) -> 0 extra messages sent
    for step in range(1, 10):
        reloaded_store = AlertStateStore(tmp_path / "ops" / "alert_state.json")
        res = dispatch_alerts(
            snapshot_date="2026-12-02",
            crawl_rows=crawl_rows,
            anomaly_rows=anomaly_rows,
            fake_promo_rows=[],
            alert_cfg=cfg,
            state_store=reloaded_store,
            client=client,
            now_utc=base_time + timedelta(minutes=10 * step),
        )
        assert res["sent"] == 0
        assert res["suppressed"] == 2

    assert len(sent_payloads) == 2


def test_dry_run_and_secret_not_leaked_on_error(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    secret_url = "https://discord.com/api/webhooks/999999/do-not-leak-me"
    dry_client = DiscordWebhookClient(SecretStr(secret_url), dry_run=True)
    state_store = AlertStateStore(tmp_path / "alert_state.json")

    summary = dispatch_alerts(
        snapshot_date="2026-12-02",
        crawl_rows=[],
        anomaly_rows=[],
        fake_promo_rows=[],
        alert_cfg=AlertConfig(),
        state_store=state_store,
        client=dry_client,
    )
    assert summary["sent"] == 1
    captured = capsys.readouterr().out
    assert "[alert:DRY-RUN]" in captured
    assert "do-not-leak-me" not in captured

    # Verify HTTP error message never leaks the Webhook URL
    def _error_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text="bad payload")

    bad_client = DiscordWebhookClient(
        SecretStr(secret_url),
        dry_run=False,
        http_client=httpx.Client(transport=httpx.MockTransport(_error_handler)),
    )
    with pytest.raises(RuntimeError) as exc_info:
        dispatch_alerts(
            snapshot_date="2026-12-03",
            crawl_rows=[],
            anomaly_rows=[],
            fake_promo_rows=[],
            alert_cfg=AlertConfig(cooldown_hours=0),
            state_store=state_store,
            client=bad_client,
        )
    assert "do-not-leak-me" not in str(exc_info.value)
