"""Offline unit tests for dashboard FinOps queries, transforms, theme, and Docker config."""

from __future__ import annotations

import pickle
import re
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml

from src.dashboard.queries import (
    CRAWL_HEALTH_COLUMNS,
    OVERVIEW_COLUMNS,
    PRICE_EVENTS_COLUMNS,
    PROMO_QUALITY_COLUMNS,
    QueryResult,
    build_crawl_health_sql,
    build_date_bounds_sql,
    build_overview_products_sql,
    build_price_change_events_sql,
    build_promo_quality_sql,
    compute_crawl_health_kpis,
    compute_overview_kpis,
    compute_promo_kpis,
    date_range_params,
    enrich_category_names,
    execute_bq_query,
    filter_dashboard_df,
    load_category_name_map,
    select_deep_discount_products,
    summarize_by_category,
    summarize_by_seller_group,
    summarize_promo_by_group,
)
from src.dashboard.theme import (
    SELLER_GROUP_COLORS,
    format_bytes,
    format_int,
    format_ms,
    format_pct,
    format_vnd,
    slo_badge,
)


class _FakeJob:
    def __init__(self, rows: list[dict[str, Any]], bytes_processed: int, bytes_billed: int) -> None:
        self._rows = rows
        self.total_bytes_processed = bytes_processed
        self.total_bytes_billed = bytes_billed

    def result(self) -> list[dict[str, Any]]:
        return self._rows


class _FakeBQClient:
    def __init__(self, rows: list[dict[str, Any]], bytes_processed: int = 2048) -> None:
        self._rows = rows
        self._bytes_processed = bytes_processed
        self.calls: list[dict[str, Any]] = []

    def query(self, sql: str, job_config: Any = None, location: str | None = None) -> _FakeJob:
        self.calls.append({"sql": sql, "job_config": job_config, "location": location})
        return _FakeJob(self._rows, self._bytes_processed, self._bytes_processed)


def test_sql_builders_enforce_finops_guardrails() -> None:
    sqls = [
        build_overview_products_sql("proj", "tiki_dev_marts"),
        build_price_change_events_sql("proj", "tiki_dev_intermediate", limit=250),
        build_promo_quality_sql("proj", "tiki_dev_marts"),
        build_crawl_health_sql("proj", "tiki_dev_marts"),
    ]
    for sql in sqls:
        assert not re.search(r"\bSELECT\s+\*", sql, flags=re.IGNORECASE)
        assert "WHERE snapshot_date BETWEEN @start_date AND @end_date" in sql

    bounds_sql = build_date_bounds_sql("proj", "tiki_dev_marts")
    assert not re.search(r"\bSELECT\s+\*", bounds_sql, flags=re.IGNORECASE)
    assert "`proj.tiki_dev_marts.fct_product_daily`" in bounds_sql
    assert "LIMIT 250" in sqls[1]


def test_execute_bq_query_collects_telemetry_and_handles_empty_rows() -> None:
    params = date_range_params("2026-12-01", "2026-12-02")
    client = _FakeBQClient(
        rows=[
            {
                "product_id": 101,
                "name": "Chuột không dây",
                "brand_name": "Logitech",
                "category_id": "1815",
                "seller_group": "Tiki Trading",
                "snapshot_date": "2026-12-02",
                "price": 350000,
                "original_price": 500000,
                "discount_depth": 0.30,
                "is_flash_deal": False,
                "is_pricing_error_anomaly": False,
                "price_zscore_30d": None,
                "history_days_count": 2,
                "has_sufficient_history": False,
            }
        ],
        bytes_processed=1_048_576,
    )
    res = execute_bq_query(
        client,
        build_overview_products_sql("proj", "tiki_dev_marts"),
        params=params,
        location="asia-southeast1",
        query_name="overview_products",
        expected_columns=OVERVIEW_COLUMNS,
    )
    assert isinstance(res, QueryResult)
    assert res.bytes_processed == 1_048_576
    assert res.bytes_billed == 1_048_576
    assert res.query_ms >= 0.0
    assert list(res.df.columns) == list(OVERVIEW_COLUMNS)
    assert len(res.df) == 1
    assert client.calls[0]["location"] == "asia-southeast1"

    # QueryResult must remain picklable for @st.cache_data
    restored = pickle.loads(pickle.dumps(res))
    assert restored.query_name == "overview_products"
    assert len(restored.df) == 1

    # Empty result still preserves expected column schema
    empty_client = _FakeBQClient(rows=[], bytes_processed=0)
    for cols, name in [
        (PRICE_EVENTS_COLUMNS, "events"),
        (PROMO_QUALITY_COLUMNS, "promo"),
        (CRAWL_HEALTH_COLUMNS, "health"),
    ]:
        empty_res = execute_bq_query(
            empty_client,
            "SELECT 1",
            location="asia-southeast1",
            query_name=name,
            expected_columns=cols,
        )
        assert empty_res.df.empty
        assert list(empty_res.df.columns) == list(cols)


def test_category_enrichment_and_in_memory_filtering() -> None:
    cat_map = load_category_name_map()
    assert set(cat_map.keys()) == {"1815", "1520", "1789", "1846", "1883"}

    raw_df = pd.DataFrame(
        [
            {"product_id": 1, "category_id": "1815", "seller_group": "Tiki Trading", "price": 100},
            {
                "product_id": 2,
                "category_id": "1520",
                "seller_group": "Verified Store",
                "price": 200,
            },
            {"product_id": 3, "category_id": "1883", "seller_group": "Marketplace", "price": 300},
        ]
    )
    enriched = enrich_category_names(raw_df, cat_map)
    assert "category_name" not in raw_df.columns
    assert enriched.loc[0, "category_name"] == "Thiết Bị Số - Phụ Kiện Số"

    filtered = filter_dashboard_df(
        enriched,
        category_ids=["1815", "1520"],
        seller_groups=["Tiki Trading"],
    )
    assert len(filtered) == 1
    assert filtered.iloc[0]["product_id"] == 1


def test_overview_kpis_and_summaries_use_latest_snapshot() -> None:
    products_df = pd.DataFrame(
        [
            {
                "product_id": 1,
                "category_id": "1815",
                "category_name": "Thiết Bị Số",
                "seller_group": "Tiki Trading",
                "snapshot_date": "2026-12-01",
                "price": 100000,
                "discount_depth": 0.0,
            },
            {
                "product_id": 1,
                "category_id": "1815",
                "category_name": "Thiết Bị Số",
                "seller_group": "Tiki Trading",
                "snapshot_date": "2026-12-02",
                "price": 200000,
                "discount_depth": 0.20,
            },
            {
                "product_id": 2,
                "category_id": "1520",
                "category_name": "Làm Đẹp",
                "seller_group": "Marketplace",
                "snapshot_date": "2026-12-02",
                "price": 400000,
                "discount_depth": 0.05,
            },
        ]
    )
    events_df = pd.DataFrame(
        [
            {"product_id": 1, "direction": "UP"},
            {"product_id": 9, "direction": "DOWN"},
            {"product_id": 10, "direction": "DOWN"},
        ]
    )
    kpis = compute_overview_kpis(products_df, events_df)
    assert kpis["latest_snapshot_date"] == "2026-12-02"
    assert kpis["total_skus"] == 2
    assert kpis["avg_price"] == pytest.approx(300000.0)
    assert kpis["median_price"] == pytest.approx(300000.0)
    assert kpis["promo_share"] == pytest.approx(0.5)
    assert kpis["price_change_count"] == 3
    assert kpis["price_drop_count"] == 2
    assert kpis["price_increase_count"] == 1

    cat_summary = summarize_by_category(products_df)
    assert len(cat_summary) == 2
    seller_summary = summarize_by_seller_group(products_df)
    assert list(seller_summary["seller_group"]) == ["Tiki Trading", "Marketplace"]
    assert seller_summary["sku_share"].sum() == pytest.approx(1.0)

    empty_kpis = compute_overview_kpis(pd.DataFrame(columns=OVERVIEW_COLUMNS), pd.DataFrame())
    assert empty_kpis["total_skus"] == 0
    assert empty_kpis["avg_price"] is None


def test_promo_quality_handles_insufficient_and_sufficient_history() -> None:
    # Case 1: < 14 days history -> is_fake_promo is NULL across all rows
    early_df = pd.DataFrame(
        [
            {
                "product_id": 1,
                "name": "SP A",
                "brand_name": "BrandX",
                "category_id": "1815",
                "category_name": "Thiết Bị Số",
                "seller_group": "Marketplace",
                "snapshot_date": "2026-12-02",
                "price": 100000,
                "original_price": 200000,
                "discount_depth": 0.50,
                "is_promo_listed": True,
                "is_flash_deal": True,
                "reference_price_30d": 100000,
                "history_days_count": 2,
                "has_sufficient_history": False,
                "is_fake_promo": None,
            },
            {
                "product_id": 2,
                "name": "SP B",
                "brand_name": "BrandY",
                "category_id": "1815",
                "category_name": "Thiết Bị Số",
                "seller_group": "Tiki Trading",
                "snapshot_date": "2026-12-02",
                "price": 300000,
                "original_price": 300000,
                "discount_depth": 0.0,
                "is_promo_listed": False,
                "is_flash_deal": False,
                "reference_price_30d": 300000,
                "history_days_count": 2,
                "has_sufficient_history": False,
                "is_fake_promo": None,
            },
        ]
    )
    early_kpis = compute_promo_kpis(early_df)
    assert early_kpis["has_any_sufficient_history"] is False
    assert early_kpis["max_history_days"] == 2
    assert early_kpis["fake_promo_rate"] is None
    assert early_kpis["promo_listed_rate"] == pytest.approx(0.5)
    assert early_kpis["avg_discount_depth_listed"] == pytest.approx(0.5)
    assert early_kpis["flash_deal_count"] == 1

    deep_early = select_deep_discount_products(early_df, min_discount_depth=0.30)
    assert len(deep_early) == 1
    assert deep_early.iloc[0]["fake_promo_status"] == "Chưa đủ 14 ngày"

    # Case 2: >= 14 days history -> compute exact fake_promo_rate
    mature_df = early_df.copy()
    mature_df["history_days_count"] = 20
    mature_df["has_sufficient_history"] = True
    mature_df["is_fake_promo"] = [True, False]
    mature_kpis = compute_promo_kpis(mature_df)
    assert mature_kpis["has_any_sufficient_history"] is True
    assert mature_kpis["fake_promo_count"] == 1
    assert mature_kpis["fake_promo_rate"] == pytest.approx(0.5)

    grouped_seller = summarize_promo_by_group(mature_df, "seller_group")
    assert len(grouped_seller) == 2
    deep_mature = select_deep_discount_products(mature_df, min_discount_depth=0.30)
    assert deep_mature.iloc[0]["fake_promo_status"] == "Giảm giá ảo"


def test_crawl_health_kpis_weighted_and_zero_safe() -> None:
    crawl_df = pd.DataFrame(
        [
            {
                "category_id": "1815",
                "snapshot_date": "2026-12-02",
                "total_runs": 2,
                "successful_runs": 2,
                "pages_requested": 50,
                "pages_succeeded": 49,
                "avg_coverage_rate": 0.98,
                "total_items_collected": 1000,
                "total_rejected_records": 10,
                "total_schema_drifts": 0,
                "avg_latency_ms": 200.0,
            },
            {
                "category_id": "1789",
                "snapshot_date": "2026-12-02",
                "total_runs": 1,
                "successful_runs": 1,
                "pages_requested": 3,
                "pages_succeeded": 3,
                "avg_coverage_rate": 1.00,
                "total_items_collected": 112,
                "total_rejected_records": 0,
                "total_schema_drifts": 1,
                "avg_latency_ms": 100.0,
            },
        ]
    )
    kpis = compute_crawl_health_kpis(crawl_df)
    assert kpis["page_success_rate"] == pytest.approx(52 / 53)
    assert kpis["avg_coverage_rate"] == pytest.approx(0.99)
    assert kpis["dlq_rate"] == pytest.approx(10 / 1122)
    assert kpis["total_schema_drifts"] == 1
    assert kpis["avg_latency_ms"] == pytest.approx(150.0)

    empty_kpis = compute_crawl_health_kpis(pd.DataFrame(columns=CRAWL_HEALTH_COLUMNS))
    assert empty_kpis["page_success_rate"] is None
    assert empty_kpis["dlq_rate"] is None


def test_theme_formatters_and_slo_badges() -> None:
    assert set(SELLER_GROUP_COLORS.keys()) == {"Tiki Trading", "Verified Store", "Marketplace"}
    assert format_vnd(None) == "n/a"
    assert format_vnd(float("nan")) == "n/a"
    assert format_vnd(1250000) == "1,250,000 ₫"
    assert format_pct(None) == "n/a"
    assert format_pct(0.256, decimals=1) == "25.6%"
    assert format_int(None) == "n/a"
    assert format_int(4200) == "4,200"
    assert format_ms(None) == "n/a"
    assert format_ms(245.4) == "245 ms"
    assert format_bytes(1048576) == "1.00 MB"

    assert slo_badge(None, good_threshold=0.95, warn_threshold=0.90) == "⚪ n/a"
    assert slo_badge(0.99, good_threshold=0.98, warn_threshold=0.95) == "🟢 Đạt SLO"
    assert slo_badge(0.96, good_threshold=0.98, warn_threshold=0.95) == "🟡 Cảnh báo"
    assert slo_badge(0.80, good_threshold=0.98, warn_threshold=0.95) == "🔴 Vi phạm SLO"
    assert (
        slo_badge(0.005, good_threshold=0.01, warn_threshold=0.02, higher_is_better=False)
        == "🟢 Đạt SLO"
    )


def test_docker_compose_streamlit_ui_profile_and_pinned_versions() -> None:
    compose_path = Path("docker-compose.yml")
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    svc = data["services"]["streamlit"]
    assert svc["profiles"] == ["ui"]
    assert svc["mem_limit"] == "512m"
    assert not str(svc["image"]).endswith(":latest")

    dockerfile_text = Path("infra/streamlit/Dockerfile").read_text(encoding="utf-8")
    assert ":latest" not in dockerfile_text
    assert "python:3.11.11-slim" in dockerfile_text
