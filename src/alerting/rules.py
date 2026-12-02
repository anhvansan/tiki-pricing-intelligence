"""Pure alerting rules and Discord Embed formatters for system health & pricing anomalies."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from src.common.config import load_yaml_config

Severity = Literal["critical", "warning", "info"]

COLOR_CRITICAL = 0xE74C3C  # Red
COLOR_WARNING = 0xF39C12   # Yellow / Amber
COLOR_INFO = 0x2ECC71      # Green

SEVERITY_COLORS: dict[Severity, int] = {
    "critical": COLOR_CRITICAL,
    "warning": COLOR_WARNING,
    "info": COLOR_INFO,
}


@dataclass(frozen=True)
class AlertConfig:
    """Typed alerting thresholds and anti-spam cooldown settings."""

    low_coverage_rate: float = 0.90
    high_dlq_rate: float = 0.02
    schema_drift_count: int = 0
    pricing_error_zscore: float = -2.5
    fake_promo_top_n: int = 5
    cooldown_hours: int = 6


@dataclass(frozen=True)
class AlertEvent:
    """Normalized alert event prior to deduplication and Discord Embed rendering."""

    alert_type: str
    entity_id: str
    snapshot_date: str
    severity: Severity
    title: str
    description: str
    fields: list[dict[str, Any]] = field(default_factory=list)

    @property
    def dedup_key(self) -> str:
        """Daily deduplication key `(alert_type, entity_id, snapshot_date)`."""
        return f"{self.alert_type}|{self.entity_id}|{self.snapshot_date}"

    @property
    def cooldown_key(self) -> str:
        """Cross-run cooldown key `(alert_type, entity_id)`."""
        return f"{self.alert_type}|{self.entity_id}"


def load_alert_config(config_dir: Path | None = None) -> AlertConfig:
    """Load `config/alerts.yaml` into `AlertConfig`."""
    data = load_yaml_config("alerts.yaml", config_dir=config_dir)
    thresholds = data.get("thresholds", {})
    anti_spam = data.get("anti_spam", {})
    return AlertConfig(
        low_coverage_rate=float(thresholds.get("low_coverage_rate", 0.90)),
        high_dlq_rate=float(thresholds.get("high_dlq_rate", 0.02)),
        schema_drift_count=int(thresholds.get("schema_drift_count", 0)),
        pricing_error_zscore=float(thresholds.get("pricing_error_zscore", -2.5)),
        fake_promo_top_n=int(thresholds.get("fake_promo_top_n", 5)),
        cooldown_hours=int(anti_spam.get("cooldown_hours", 6)),
    )


def evaluate_crawl_health(
    rows: Sequence[Mapping[str, Any]],
    cfg: AlertConfig,
) -> list[AlertEvent]:
    """Evaluate system-health rows (`mart_crawl_health`) into Critical Discord alerts."""
    alerts: list[AlertEvent] = []
    for row in rows:
        cat_id = str(row.get("category_id", "unknown"))
        cat_name = str(row.get("category_name") or cat_id)
        snap_date = str(row.get("snapshot_date", ""))
        total_runs = int(row.get("total_runs") or 0)
        successful_runs = int(row.get("successful_runs") or 0)
        avg_coverage = float(row.get("avg_coverage_rate") or 0.0)
        min_coverage = float(row.get("min_coverage_rate") or 0.0)
        dlq_rate = float(row.get("dlq_rate") or 0.0)
        drift_count = int(row.get("total_schema_drifts") or 0)

        if total_runs > 0 and successful_runs < total_runs:
            alerts.append(
                AlertEvent(
                    alert_type="circuit_breaker_or_crawl_failure",
                    entity_id=cat_id,
                    snapshot_date=snap_date,
                    severity="critical",
                    title=f"[CRITICAL] Crawl Failure / Circuit Breaker — {cat_name}",
                    description=(
                        f"Danh mục `{cat_id}` có lượt crawl thất bại hoặc kích hoạt "
                        "Circuit Breaker."
                    ),
                    fields=[
                        {"name": "Category", "value": f"`{cat_id}` ({cat_name})", "inline": True},
                        {
                            "name": "Successful / Total",
                            "value": f"{successful_runs} / {total_runs}",
                            "inline": True,
                        },
                        {"name": "Snapshot Date", "value": snap_date, "inline": True},
                    ],
                )
            )

        if total_runs > 0 and min_coverage < cfg.low_coverage_rate:
            alerts.append(
                AlertEvent(
                    alert_type="low_coverage",
                    entity_id=cat_id,
                    snapshot_date=snap_date,
                    severity="critical",
                    title=f"[CRITICAL] Low Crawl Coverage — {cat_name}",
                    description=(
                        f"Coverage danh mục `{cat_id}` xuống dưới ngưỡng "
                        f"`{cfg.low_coverage_rate:.0%}`."
                    ),
                    fields=[
                        {"name": "Min Coverage", "value": f"{min_coverage:.2%}", "inline": True},
                        {"name": "Avg Coverage", "value": f"{avg_coverage:.2%}", "inline": True},
                        {"name": "Snapshot Date", "value": snap_date, "inline": True},
                    ],
                )
            )

        if dlq_rate > cfg.high_dlq_rate:
            alerts.append(
                AlertEvent(
                    alert_type="high_dlq",
                    entity_id=cat_id,
                    snapshot_date=snap_date,
                    severity="critical",
                    title=f"[CRITICAL] High DLQ Error Rate — {cat_name}",
                    description=(
                        f"Tỷ lệ bản ghi lỗi vào `rejected/` vượt ngưỡng "
                        f"`{cfg.high_dlq_rate:.1%}`."
                    ),
                    fields=[
                        {"name": "DLQ Rate", "value": f"{dlq_rate:.2%}", "inline": True},
                        {
                            "name": "Rejected Rows",
                            "value": str(row.get("total_rejected_records") or 0),
                            "inline": True,
                        },
                        {"name": "Snapshot Date", "value": snap_date, "inline": True},
                    ],
                )
            )

        if drift_count > cfg.schema_drift_count:
            alerts.append(
                AlertEvent(
                    alert_type="schema_drift",
                    entity_id=cat_id,
                    snapshot_date=snap_date,
                    severity="critical",
                    title=f"[CRITICAL] Tiki API Schema Drift — {cat_name}",
                    description="Phát hiện thay đổi cấu trúc JSON từ Tiki API so với Contract v1.",
                    fields=[
                        {"name": "Drift Count", "value": str(drift_count), "inline": True},
                        {"name": "Category", "value": f"`{cat_id}`", "inline": True},
                        {"name": "Snapshot Date", "value": snap_date, "inline": True},
                    ],
                )
            )
    return alerts


def evaluate_pricing_anomalies(
    rows: Sequence[Mapping[str, Any]],
    cfg: AlertConfig,
) -> list[AlertEvent]:
    """Evaluate `fct_product_daily` anomaly rows (`price_zscore_30d < -2.5`)."""
    alerts: list[AlertEvent] = []
    for row in rows:
        zscore = row.get("price_zscore_30d")
        is_flagged = bool(row.get("is_pricing_error_anomaly"))
        if zscore is None:
            continue
        zscore_val = float(zscore)
        if not is_flagged and zscore_val >= cfg.pricing_error_zscore:
            continue

        product_id = str(row.get("product_id", "unknown"))
        snap_date = str(row.get("snapshot_date", ""))
        name = str(row.get("name") or f"SKU {product_id}")[:80]
        price = int(row.get("price") or 0)
        mean_30d = float(row.get("price_mean_30d") or 0.0)

        alerts.append(
            AlertEvent(
                alert_type="pricing_error_anomaly",
                entity_id=product_id,
                snapshot_date=snap_date,
                severity="warning",
                title=f"[WARNING] Pricing Error Anomaly — SKU {product_id}",
                description=f"**{name}** giảm giá sốc bất thường (nghi lỗi nhập giá).",
                fields=[
                    {"name": "Current Price", "value": f"{price:,} VND", "inline": True},
                    {"name": "30d Mean", "value": f"{mean_30d:,.0f} VND", "inline": True},
                    {"name": "Z-Score", "value": f"{zscore_val:.2f}", "inline": True},
                    {
                        "name": "Category",
                        "value": str(row.get("category_id", "n/a")),
                        "inline": True,
                    },
                    {
                        "name": "Seller Group",
                        "value": str(row.get("seller_group", "n/a")),
                        "inline": True,
                    },
                    {"name": "Snapshot Date", "value": snap_date, "inline": True},
                ],
            )
        )
    return alerts


def evaluate_fake_promos(
    rows: Sequence[Mapping[str, Any]],
    cfg: AlertConfig,
) -> list[AlertEvent]:
    """Build a Warning summary embed for top `is_fake_promo = TRUE` SKUs on the snapshot date."""
    fake_rows = [r for r in rows if bool(r.get("is_fake_promo"))]
    if not fake_rows:
        return []

    snap_date = str(fake_rows[0].get("snapshot_date", ""))
    sorted_rows = sorted(
        fake_rows,
        key=lambda r: float(r.get("discount_depth") or 0.0),
        reverse=True,
    )
    top_rows = sorted_rows[: cfg.fake_promo_top_n]

    lines: list[str] = []
    for idx, r in enumerate(top_rows, start=1):
        sku_name = str(r.get("name") or f"SKU {r.get('product_id')}")[:55]
        depth = float(r.get("discount_depth") or 0.0)
        price = int(r.get("price") or 0)
        orig = int(r.get("original_price") or 0)
        ref = float(r.get("reference_price_30d") or 0.0)
        lines.append(
            f"{idx}. `{r.get('product_id')}` **{sku_name}** — "
            f"giảm mác `{depth:.0%}` ({price:,}đ vs gốc {orig:,}đ, median 30d: {ref:,.0f}đ)"
        )

    return [
        AlertEvent(
            alert_type="fake_promo_summary",
            entity_id="all_categories",
            snapshot_date=snap_date,
            severity="warning",
            title=f"[WARNING] Phát hiện {len(fake_rows)} SKU Giảm Giá Ảo ({snap_date})",
            description="\n".join(lines),
            fields=[
                {"name": "Total Fake Promos", "value": str(len(fake_rows)), "inline": True},
                {"name": "Snapshot Date", "value": snap_date, "inline": True},
            ],
        )
    ]


def build_daily_summary_alert(
    *,
    snapshot_date: str,
    crawl_rows: Sequence[Mapping[str, Any]],
    anomaly_count: int,
    fake_promo_count: int,
) -> AlertEvent:
    """Build a Green (`info`) daily pipeline summary Discord Embed."""
    total_cats = len(crawl_rows)
    total_items = sum(int(r.get("total_items_collected") or 0) for r in crawl_rows)
    avg_cov = (
        sum(float(r.get("avg_coverage_rate") or 0.0) for r in crawl_rows) / total_cats
        if total_cats > 0
        else 0.0
    )
    total_drifts = sum(int(r.get("total_schema_drifts") or 0) for r in crawl_rows)

    return AlertEvent(
        alert_type="daily_summary",
        entity_id="platform",
        snapshot_date=snapshot_date,
        severity="info",
        title=f"[SUMMARY] Tiki Pricing Pipeline Report — {snapshot_date}",
        description="Chuỗi Airflow + dbt + BigQuery Phase 1 MVP hoàn tất.",
        fields=[
            {"name": "Categories", "value": str(total_cats), "inline": True},
            {"name": "Items Collected", "value": f"{total_items:,}", "inline": True},
            {"name": "Avg Coverage", "value": f"{avg_cov:.2%}", "inline": True},
            {"name": "Schema Drifts", "value": str(total_drifts), "inline": True},
            {"name": "Price Anomalies", "value": str(anomaly_count), "inline": True},
            {"name": "Fake Promos", "value": str(fake_promo_count), "inline": True},
        ],
    )


def format_discord_embed(
    event: AlertEvent,
    *,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Render an `AlertEvent` into a Discord Webhook JSON payload with colored Embed."""
    ts = (now_utc or datetime.now(UTC)).isoformat()
    embed: dict[str, Any] = {
        "title": event.title[:256],
        "description": event.description[:4096],
        "color": SEVERITY_COLORS[event.severity],
        "fields": event.fields[:25],
        "timestamp": ts,
        "footer": {"text": f"tiki-pricing-intelligence • {event.alert_type}"},
    }
    return {
        "username": "Tiki Pricing Sentinel",
        "embeds": [embed],
    }
