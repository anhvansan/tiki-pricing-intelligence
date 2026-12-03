"""BigQuery FinOps query layer, Streamlit cache wrappers, and pure DataFrame transforms."""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st
from google.cloud import bigquery

from src.common.config import get_settings, load_yaml_config
from src.crawler.parser import VN_TIMEZONE
from src.loader.gcs_uploader import resolve_credentials_path

CACHE_TTL_SECONDS = 3600

SELLER_GROUPS: tuple[str, ...] = ("Tiki Trading", "Verified Store", "Marketplace")

OVERVIEW_COLUMNS: tuple[str, ...] = (
    "product_id",
    "name",
    "brand_name",
    "category_id",
    "seller_group",
    "snapshot_date",
    "price",
    "original_price",
    "discount_depth",
    "is_flash_deal",
    "is_pricing_error_anomaly",
    "price_zscore_30d",
    "history_days_count",
    "has_sufficient_history",
)

PRICE_EVENTS_COLUMNS: tuple[str, ...] = (
    "product_id",
    "name",
    "brand_name",
    "category_id",
    "seller_group",
    "snapshot_date",
    "prev_snapshot_date",
    "gap_days",
    "prev_price",
    "new_price",
    "price_change_vnd",
    "price_change_pct",
    "direction",
    "discount_depth",
)

PROMO_QUALITY_COLUMNS: tuple[str, ...] = (
    "product_id",
    "name",
    "brand_name",
    "category_id",
    "seller_group",
    "snapshot_date",
    "price",
    "original_price",
    "discount_rate",
    "discount_depth",
    "is_promo_listed",
    "is_flash_deal",
    "reference_price_30d",
    "history_days_count",
    "has_sufficient_history",
    "price_to_ref_ratio",
    "original_to_ref_ratio",
    "is_fake_promo",
)

CRAWL_HEALTH_COLUMNS: tuple[str, ...] = (
    "category_id",
    "category_name",
    "snapshot_date",
    "total_runs",
    "successful_runs",
    "pages_requested",
    "pages_succeeded",
    "pages_failed",
    "page_success_rate",
    "avg_latency_ms",
    "avg_coverage_rate",
    "min_coverage_rate",
    "total_items_collected",
    "total_rejected_records",
    "dlq_rate",
    "total_schema_drifts",
    "latest_crawled_at",
)


@dataclass(frozen=True)
class QueryResult:
    """Container for BigQuery query results and FinOps telemetry."""

    df: pd.DataFrame
    bytes_processed: int
    bytes_billed: int
    query_ms: float
    query_name: str
    fetched_at_utc: str


def build_date_bounds_sql(project_id: str, marts_dataset: str) -> str:
    """Return SQL querying min and max `snapshot_date` from `fct_product_daily`."""
    return (
        "SELECT\n"
        "    CAST(MIN(snapshot_date) AS STRING) AS min_date,\n"
        "    CAST(MAX(snapshot_date) AS STRING) AS max_date\n"
        f"FROM `{project_id}.{marts_dataset}.fct_product_daily`"
    )


def build_overview_products_sql(project_id: str, marts_dataset: str) -> str:
    """Return partition-pruned explicit-column SQL for `fct_product_daily`."""
    return (
        "SELECT\n"
        "    product_id,\n"
        "    name,\n"
        "    brand_name,\n"
        "    category_id,\n"
        "    seller_group,\n"
        "    CAST(snapshot_date AS STRING) AS snapshot_date,\n"
        "    price,\n"
        "    original_price,\n"
        "    discount_depth,\n"
        "    is_flash_deal,\n"
        "    is_pricing_error_anomaly,\n"
        "    price_zscore_30d,\n"
        "    history_days_count,\n"
        "    has_sufficient_history\n"
        f"FROM `{project_id}.{marts_dataset}.fct_product_daily`\n"
        "WHERE snapshot_date BETWEEN @start_date AND @end_date"
    )


def build_price_change_events_sql(
    project_id: str,
    intermediate_dataset: str,
    *,
    limit: int = 500,
) -> str:
    """Return partition-pruned explicit-column SQL for `int_price_change_events`."""
    safe_limit = max(1, int(limit))
    return (
        "SELECT\n"
        "    product_id,\n"
        "    name,\n"
        "    brand_name,\n"
        "    category_id,\n"
        "    seller_group,\n"
        "    CAST(snapshot_date AS STRING) AS snapshot_date,\n"
        "    CAST(prev_snapshot_date AS STRING) AS prev_snapshot_date,\n"
        "    gap_days,\n"
        "    prev_price,\n"
        "    new_price,\n"
        "    price_change_vnd,\n"
        "    price_change_pct,\n"
        "    direction,\n"
        "    discount_depth\n"
        f"FROM `{project_id}.{intermediate_dataset}.int_price_change_events`\n"
        "WHERE snapshot_date BETWEEN @start_date AND @end_date\n"
        "ORDER BY snapshot_date DESC, ABS(price_change_pct) DESC\n"
        f"LIMIT {safe_limit}"
    )


def build_promo_quality_sql(project_id: str, marts_dataset: str) -> str:
    """Return partition-pruned explicit-column SQL for `mart_promo_quality`."""
    return (
        "SELECT\n"
        "    product_id,\n"
        "    name,\n"
        "    brand_name,\n"
        "    category_id,\n"
        "    seller_group,\n"
        "    CAST(snapshot_date AS STRING) AS snapshot_date,\n"
        "    price,\n"
        "    original_price,\n"
        "    discount_rate,\n"
        "    discount_depth,\n"
        "    is_promo_listed,\n"
        "    is_flash_deal,\n"
        "    reference_price_30d,\n"
        "    history_days_count,\n"
        "    has_sufficient_history,\n"
        "    price_to_ref_ratio,\n"
        "    original_to_ref_ratio,\n"
        "    is_fake_promo\n"
        f"FROM `{project_id}.{marts_dataset}.mart_promo_quality`\n"
        "WHERE snapshot_date BETWEEN @start_date AND @end_date"
    )


def build_crawl_health_sql(project_id: str, marts_dataset: str) -> str:
    """Return partition-pruned explicit-column SQL for `mart_crawl_health`."""
    return (
        "SELECT\n"
        "    category_id,\n"
        "    category_name,\n"
        "    CAST(snapshot_date AS STRING) AS snapshot_date,\n"
        "    total_runs,\n"
        "    successful_runs,\n"
        "    pages_requested,\n"
        "    pages_succeeded,\n"
        "    pages_failed,\n"
        "    page_success_rate,\n"
        "    avg_latency_ms,\n"
        "    avg_coverage_rate,\n"
        "    min_coverage_rate,\n"
        "    total_items_collected,\n"
        "    total_rejected_records,\n"
        "    dlq_rate,\n"
        "    total_schema_drifts,\n"
        "    latest_crawled_at\n"
        f"FROM `{project_id}.{marts_dataset}.mart_crawl_health`\n"
        "WHERE snapshot_date BETWEEN @start_date AND @end_date\n"
        "ORDER BY snapshot_date DESC, category_id ASC"
    )


def date_range_params(start_date: str, end_date: str) -> list[bigquery.ScalarQueryParameter]:
    """Build BigQuery DATE parameters for partition pruning."""
    return [
        bigquery.ScalarQueryParameter("start_date", "DATE", start_date),
        bigquery.ScalarQueryParameter("end_date", "DATE", end_date),
    ]


def execute_bq_query(
    client: Any,
    sql: str,
    *,
    params: Sequence[bigquery.ScalarQueryParameter] = (),
    location: str,
    query_name: str,
    expected_columns: Sequence[str] | None = None,
) -> QueryResult:
    """Execute a BigQuery query without `db-dtypes` and collect FinOps bytes/latency."""
    t0 = time.perf_counter()
    cfg = bigquery.QueryJobConfig(query_parameters=list(params))
    job = client.query(sql, job_config=cfg, location=location)
    rows = [dict(row) for row in job.result()]
    query_ms = (time.perf_counter() - t0) * 1000.0

    if rows:
        df = pd.DataFrame(rows)
        if expected_columns:
            for col in expected_columns:
                if col not in df.columns:
                    df[col] = pd.NA
    else:
        df = pd.DataFrame(columns=list(expected_columns or ()))

    bytes_processed = int(getattr(job, "total_bytes_processed", 0) or 0)
    bytes_billed = int(getattr(job, "total_bytes_billed", 0) or 0)
    fetched_at_utc = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")

    return QueryResult(
        df=df,
        bytes_processed=bytes_processed,
        bytes_billed=bytes_billed,
        query_ms=query_ms,
        query_name=query_name,
        fetched_at_utc=fetched_at_utc,
    )


@st.cache_resource
def get_bq_client() -> bigquery.Client:
    """Create a cached BigQuery client using `.env` settings and Service Account JSON."""
    settings = get_settings()
    cred_path = resolve_credentials_path(settings.google_application_credentials)
    if cred_path.exists():
        return bigquery.Client.from_service_account_json(
            str(cred_path),
            project=settings.gcp_project_id,
            location=settings.bq_location,
        )
    return bigquery.Client(
        project=settings.gcp_project_id,
        location=settings.bq_location,
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_date_bounds() -> tuple[str, str]:
    """Fetch available `(min_date, max_date)` from BigQuery `fct_product_daily`."""
    settings = get_settings()
    client = get_bq_client()
    sql = build_date_bounds_sql(settings.gcp_project_id, settings.bq_datasets["marts"])
    res = execute_bq_query(
        client,
        sql,
        location=settings.bq_location,
        query_name="date_bounds",
        expected_columns=("min_date", "max_date"),
    )
    today_vn = datetime.now(UTC).astimezone(VN_TIMEZONE).date().isoformat()
    if res.df.empty:
        return today_vn, today_vn
    row = res.df.iloc[0]
    min_d = str(row["min_date"]) if pd.notna(row["min_date"]) and row["min_date"] else today_vn
    max_d = str(row["max_date"]) if pd.notna(row["max_date"]) and row["max_date"] else today_vn
    return min_d, max_d


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_overview_products(start_date: str, end_date: str) -> QueryResult:
    """Load cached daily product metrics from `fct_product_daily`."""
    settings = get_settings()
    client = get_bq_client()
    sql = build_overview_products_sql(settings.gcp_project_id, settings.bq_datasets["marts"])
    return execute_bq_query(
        client,
        sql,
        params=date_range_params(start_date, end_date),
        location=settings.bq_location,
        query_name="overview_products",
        expected_columns=OVERVIEW_COLUMNS,
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_price_change_events(
    start_date: str,
    end_date: str,
    limit: int = 500,
) -> QueryResult:
    """Load cached price change events from `int_price_change_events`."""
    settings = get_settings()
    client = get_bq_client()
    sql = build_price_change_events_sql(
        settings.gcp_project_id,
        settings.bq_datasets["intermediate"],
        limit=limit,
    )
    return execute_bq_query(
        client,
        sql,
        params=date_range_params(start_date, end_date),
        location=settings.bq_location,
        query_name="price_change_events",
        expected_columns=PRICE_EVENTS_COLUMNS,
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_promo_quality(start_date: str, end_date: str) -> QueryResult:
    """Load cached promotion quality data from `mart_promo_quality`."""
    settings = get_settings()
    client = get_bq_client()
    sql = build_promo_quality_sql(settings.gcp_project_id, settings.bq_datasets["marts"])
    return execute_bq_query(
        client,
        sql,
        params=date_range_params(start_date, end_date),
        location=settings.bq_location,
        query_name="promo_quality",
        expected_columns=PROMO_QUALITY_COLUMNS,
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_crawl_health(start_date: str, end_date: str) -> QueryResult:
    """Load cached crawl SLO metrics from `mart_crawl_health`."""
    settings = get_settings()
    client = get_bq_client()
    sql = build_crawl_health_sql(settings.gcp_project_id, settings.bq_datasets["marts"])
    return execute_bq_query(
        client,
        sql,
        params=date_range_params(start_date, end_date),
        location=settings.bq_location,
        query_name="crawl_health",
        expected_columns=CRAWL_HEALTH_COLUMNS,
    )


def load_category_name_map(config_dir: Path | None = None) -> dict[str, str]:
    """Load `{category_id: category_name}` mapping from `config/categories.yaml`."""
    cfg = load_yaml_config("categories.yaml", config_dir=config_dir)
    mapping: dict[str, str] = {}
    for item in cfg.get("categories", []):
        cat_id = str(item.get("category_id", "")).strip()
        name = str(item.get("name", cat_id)).strip()
        if cat_id:
            mapping[cat_id] = name
    return mapping


def enrich_category_names(df: pd.DataFrame, category_map: dict[str, str]) -> pd.DataFrame:
    """Return a copy of `df` with `category_name` populated from `category_id`."""
    out = df.copy()
    if "category_id" not in out.columns:
        out["category_name"] = pd.Series(dtype="object")
        return out
    cat_series = out["category_id"].astype(str)
    mapped = cat_series.map(category_map).fillna(cat_series)
    if "category_name" in out.columns:
        existing = out["category_name"].where(out["category_name"].notna(), mapped)
        out["category_name"] = existing.where(existing.astype(str).str.strip() != "", mapped)
    else:
        out["category_name"] = mapped
    return out


def filter_dashboard_df(
    df: pd.DataFrame,
    *,
    category_ids: Sequence[str] | None = None,
    seller_groups: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Filter a cached DataFrame in-memory by `category_id` and `seller_group`."""
    out = df.copy()
    if out.empty:
        return out
    if category_ids is not None and "category_id" in out.columns:
        allowed_cats = {str(c) for c in category_ids}
        out = out[out["category_id"].astype(str).isin(allowed_cats)].copy()
    if seller_groups is not None and "seller_group" in out.columns:
        allowed_groups = {str(g) for g in seller_groups}
        out = out[out["seller_group"].isin(allowed_groups)].copy()
    return out


def latest_snapshot_slice(df: pd.DataFrame) -> tuple[pd.DataFrame, str | None]:
    """Return rows from the latest `snapshot_date` in `df` alongside that date string."""
    if df.empty or "snapshot_date" not in df.columns:
        return df.copy(), None
    dates = df["snapshot_date"].dropna().astype(str)
    if dates.empty:
        return df.iloc[0:0].copy(), None
    latest = str(dates.max())
    sliced = df[df["snapshot_date"].astype(str) == latest].copy()
    return sliced, latest


def compute_overview_kpis(
    products_df: pd.DataFrame,
    events_df: pd.DataFrame,
) -> dict[str, Any]:
    """Compute Overview page KPIs using the latest snapshot for point-in-time metrics."""
    latest_df, latest_date = latest_snapshot_slice(products_df)
    if latest_df.empty:
        total_skus = 0
        avg_price = None
        median_price = None
        promo_share = None
    else:
        total_skus = int(latest_df["product_id"].nunique())
        prices = pd.to_numeric(latest_df["price"], errors="coerce").dropna()
        avg_price = float(prices.mean()) if not prices.empty else None
        median_price = float(prices.median()) if not prices.empty else None
        discounts = pd.to_numeric(latest_df["discount_depth"], errors="coerce").dropna()
        promo_share = float((discounts >= 0.10).mean()) if not discounts.empty else None

    if events_df.empty:
        price_change_count = 0
        price_drop_count = 0
        price_increase_count = 0
    else:
        price_change_count = int(len(events_df))
        directions = events_df["direction"].astype(str)
        price_drop_count = int((directions == "DOWN").sum())
        price_increase_count = int((directions == "UP").sum())

    return {
        "latest_snapshot_date": latest_date,
        "total_skus": total_skus,
        "avg_price": avg_price,
        "median_price": median_price,
        "promo_share": promo_share,
        "price_change_count": price_change_count,
        "price_drop_count": price_drop_count,
        "price_increase_count": price_increase_count,
    }


def summarize_by_category(products_df: pd.DataFrame) -> pd.DataFrame:
    """Summarize latest snapshot SKU count, avg/median price, and avg discount by category."""
    cols = [
        "category_id",
        "category_name",
        "sku_count",
        "avg_price",
        "median_price",
        "avg_discount_depth",
    ]
    latest_df, _ = latest_snapshot_slice(products_df)
    if latest_df.empty:
        return pd.DataFrame(columns=cols)

    work = latest_df.copy()
    if "category_name" not in work.columns:
        work["category_name"] = work["category_id"].astype(str)
    work["price"] = pd.to_numeric(work["price"], errors="coerce")
    work["discount_depth"] = pd.to_numeric(work["discount_depth"], errors="coerce")

    grouped = (
        work.groupby(["category_id", "category_name"], dropna=False)
        .agg(
            sku_count=("product_id", "nunique"),
            avg_price=("price", "mean"),
            median_price=("price", "median"),
            avg_discount_depth=("discount_depth", "mean"),
        )
        .reset_index()
        .sort_values("sku_count", ascending=False)
    )
    return grouped


def summarize_by_seller_group(products_df: pd.DataFrame) -> pd.DataFrame:
    """Summarize latest snapshot SKU count, share, avg price, and promo rate by seller_group."""
    cols = ["seller_group", "sku_count", "sku_share", "avg_price", "promo_rate"]
    latest_df, _ = latest_snapshot_slice(products_df)
    if latest_df.empty:
        return pd.DataFrame(columns=cols)

    work = latest_df.copy()
    work["price"] = pd.to_numeric(work["price"], errors="coerce")
    work["is_promo"] = pd.to_numeric(work["discount_depth"], errors="coerce").fillna(-1.0) >= 0.10

    grouped = (
        work.groupby("seller_group", dropna=False)
        .agg(
            sku_count=("product_id", "nunique"),
            avg_price=("price", "mean"),
            promo_rate=("is_promo", "mean"),
        )
        .reset_index()
    )
    total_skus = float(grouped["sku_count"].sum())
    grouped["sku_share"] = grouped["sku_count"] / total_skus if total_skus > 0 else 0.0
    order_map = {name: idx for idx, name in enumerate(SELLER_GROUPS)}
    grouped["_sort_order"] = grouped["seller_group"].map(order_map).fillna(99)
    grouped = grouped.sort_values(["_sort_order", "sku_count"], ascending=[True, False]).drop(
        columns=["_sort_order"]
    )
    return grouped[cols]


def compute_promo_kpis(promo_df: pd.DataFrame) -> dict[str, Any]:
    """Compute Promo Quality KPIs while guarding `is_fake_promo` when history < 14 days."""
    latest_df, latest_date = latest_snapshot_slice(promo_df)
    if latest_df.empty:
        return {
            "latest_snapshot_date": latest_date,
            "total_skus": 0,
            "promo_listed_count": 0,
            "promo_listed_rate": None,
            "avg_discount_depth_listed": None,
            "flash_deal_count": 0,
            "sufficient_history_count": 0,
            "max_history_days": 0,
            "has_any_sufficient_history": False,
            "fake_promo_count": None,
            "fake_promo_rate": None,
        }

    total_skus = int(len(latest_df))
    promo_listed = latest_df["is_promo_listed"].fillna(False).astype(bool)
    promo_listed_count = int(promo_listed.sum())
    promo_listed_rate = promo_listed_count / total_skus if total_skus > 0 else None

    listed_depths = pd.to_numeric(
        latest_df.loc[promo_listed, "discount_depth"],
        errors="coerce",
    ).dropna()
    avg_discount_depth_listed = float(listed_depths.mean()) if not listed_depths.empty else None

    flash_deal_count = int(latest_df["is_flash_deal"].fillna(False).astype(bool).sum())
    history_days = pd.to_numeric(latest_df["history_days_count"], errors="coerce").fillna(0)
    max_history_days = int(history_days.max()) if not history_days.empty else 0

    has_history = latest_df["has_sufficient_history"].fillna(False).astype(bool)
    valid_fake_mask = has_history & latest_df["is_fake_promo"].notna()
    sufficient_history_count = int(valid_fake_mask.sum())
    has_any_sufficient_history = sufficient_history_count > 0

    if has_any_sufficient_history:
        fake_series = latest_df.loc[valid_fake_mask, "is_fake_promo"].astype(bool)
        fake_promo_count: int | None = int(fake_series.sum())
        fake_promo_rate: float | None = fake_promo_count / sufficient_history_count
    else:
        fake_promo_count = None
        fake_promo_rate = None

    return {
        "latest_snapshot_date": latest_date,
        "total_skus": total_skus,
        "promo_listed_count": promo_listed_count,
        "promo_listed_rate": promo_listed_rate,
        "avg_discount_depth_listed": avg_discount_depth_listed,
        "flash_deal_count": flash_deal_count,
        "sufficient_history_count": sufficient_history_count,
        "max_history_days": max_history_days,
        "has_any_sufficient_history": has_any_sufficient_history,
        "fake_promo_count": fake_promo_count,
        "fake_promo_rate": fake_promo_rate,
    }


def summarize_promo_by_group(promo_df: pd.DataFrame, group_col: str) -> pd.DataFrame:
    """Summarize promo-listed and fake-promo rates by `category_name` or `seller_group`."""
    cols = [
        group_col,
        "sku_count",
        "promo_listed_rate",
        "avg_discount_depth",
        "sufficient_history_count",
        "fake_promo_rate",
    ]
    latest_df, _ = latest_snapshot_slice(promo_df)
    if latest_df.empty or group_col not in latest_df.columns:
        return pd.DataFrame(columns=cols)

    records: list[dict[str, Any]] = []
    for key, sub in latest_df.groupby(group_col, dropna=False):
        sku_count = int(len(sub))
        promo_listed = sub["is_promo_listed"].fillna(False).astype(bool)
        promo_listed_rate = float(promo_listed.mean()) if sku_count > 0 else None
        depths = pd.to_numeric(sub["discount_depth"], errors="coerce").dropna()
        avg_depth = float(depths.mean()) if not depths.empty else None

        has_hist = sub["has_sufficient_history"].fillna(False).astype(bool)
        valid_mask = has_hist & sub["is_fake_promo"].notna()
        suff_count = int(valid_mask.sum())
        if suff_count > 0:
            fake_rate: float | None = float(
                sub.loc[valid_mask, "is_fake_promo"].astype(bool).mean()
            )
        else:
            fake_rate = None

        records.append(
            {
                group_col: key,
                "sku_count": sku_count,
                "promo_listed_rate": promo_listed_rate,
                "avg_discount_depth": avg_depth,
                "sufficient_history_count": suff_count,
                "fake_promo_rate": fake_rate,
            }
        )

    out = pd.DataFrame(records, columns=cols)
    if group_col == "seller_group":
        order_map = {name: idx for idx, name in enumerate(SELLER_GROUPS)}
        out["_sort_order"] = out[group_col].map(order_map).fillna(99)
        out = out.sort_values("_sort_order").drop(columns=["_sort_order"])
    else:
        out = out.sort_values("promo_listed_rate", ascending=False)
    return out.reset_index(drop=True)


def select_deep_discount_products(
    promo_df: pd.DataFrame,
    *,
    min_discount_depth: float = 0.30,
    top_n: int = 100,
) -> pd.DataFrame:
    """Return latest-snapshot SKUs with `discount_depth >= min_discount_depth`."""
    latest_df, _ = latest_snapshot_slice(promo_df)
    if latest_df.empty:
        return latest_df.copy()

    work = latest_df.copy()
    work["discount_depth"] = pd.to_numeric(work["discount_depth"], errors="coerce")
    work = work[work["discount_depth"] >= float(min_discount_depth)].copy()
    if work.empty:
        return work

    def _status_label(row: pd.Series) -> str:
        raw_hist = row.get("has_sufficient_history")
        has_hist = bool(raw_hist) if pd.notna(raw_hist) else False
        fake_val = row.get("is_fake_promo")
        if not has_hist or pd.isna(fake_val):
            return "Chưa đủ 14 ngày"
        return "Giảm giá ảo" if bool(fake_val) else "Hợp lệ"

    work["fake_promo_status"] = work.apply(_status_label, axis=1)
    work["price"] = pd.to_numeric(work["price"], errors="coerce")
    work = work.sort_values(["discount_depth", "price"], ascending=[False, False]).head(top_n)
    return work.reset_index(drop=True)


def compute_crawl_health_kpis(crawl_df: pd.DataFrame) -> dict[str, Any]:
    """Compute weighted Crawl Health & Ops SLO KPIs from `mart_crawl_health`."""
    if crawl_df.empty:
        return {
            "total_runs": 0,
            "successful_runs": 0,
            "page_success_rate": None,
            "avg_coverage_rate": None,
            "dlq_rate": None,
            "total_schema_drifts": 0,
            "avg_latency_ms": None,
            "total_items_collected": 0,
            "total_rejected_records": 0,
        }

    pages_req = int(pd.to_numeric(crawl_df["pages_requested"], errors="coerce").fillna(0).sum())
    pages_ok = int(pd.to_numeric(crawl_df["pages_succeeded"], errors="coerce").fillna(0).sum())
    page_success_rate = (pages_ok / pages_req) if pages_req > 0 else None

    cov_series = pd.to_numeric(crawl_df["avg_coverage_rate"], errors="coerce").dropna()
    avg_coverage_rate = float(cov_series.mean()) if not cov_series.empty else None

    items = int(pd.to_numeric(crawl_df["total_items_collected"], errors="coerce").fillna(0).sum())
    rejected = int(
        pd.to_numeric(crawl_df["total_rejected_records"], errors="coerce").fillna(0).sum()
    )
    denom = items + rejected
    dlq_rate = (rejected / denom) if denom > 0 else None

    drifts = int(pd.to_numeric(crawl_df["total_schema_drifts"], errors="coerce").fillna(0).sum())
    lat_series = pd.to_numeric(crawl_df["avg_latency_ms"], errors="coerce").dropna()
    avg_latency_ms = float(lat_series.mean()) if not lat_series.empty else None

    total_runs = int(pd.to_numeric(crawl_df["total_runs"], errors="coerce").fillna(0).sum())
    successful_runs = int(
        pd.to_numeric(crawl_df["successful_runs"], errors="coerce").fillna(0).sum()
    )

    return {
        "total_runs": total_runs,
        "successful_runs": successful_runs,
        "page_success_rate": page_success_rate,
        "avg_coverage_rate": avg_coverage_rate,
        "dlq_rate": dlq_rate,
        "total_schema_drifts": drifts,
        "avg_latency_ms": avg_latency_ms,
        "total_items_collected": items,
        "total_rejected_records": rejected,
    }
