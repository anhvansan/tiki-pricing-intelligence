"""Page 3 — Crawl Health & Ops: Ingestion SLOs, coverage heatmap, DLQ & schema drift."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from src.dashboard.queries import (
    QueryResult,
    compute_crawl_health_kpis,
    enrich_category_names,
    filter_dashboard_df,
    load_crawl_health,
)
from src.dashboard.theme import (
    STATUS_COLORS,
    format_int,
    format_ms,
    format_pct,
    render_altair_chart,
    render_dataframe,
    slo_badge,
    style_altair_chart,
)


def render_crawl_health_page(filters: dict[str, Any]) -> list[QueryResult]:
    """Render Page 3 (Crawl Health & Ops) and return executed `QueryResult` metadata."""
    start_date: str = filters["start_date"]
    end_date: str = filters["end_date"]
    category_ids: list[str] = filters["category_ids"]
    category_map: dict[str, str] = filters["category_map"]

    st.title("Sức khỏe hệ thống (Crawl Health & Ops)")
    st.caption(
        f"Khoảng ngày vận hành: `{start_date}` ➔ `{end_date}` · "
        "Nguồn: `mart_crawl_health`"
    )

    crawl_res = load_crawl_health(start_date, end_date)
    crawl_df = enrich_category_names(
        filter_dashboard_df(crawl_res.df, category_ids=category_ids),
        category_map,
    )

    if crawl_df.empty:
        st.info(
            "Không có dữ liệu vận hành crawler trong khoảng ngày và danh mục đã chọn."
        )
        return [crawl_res]

    kpis = compute_crawl_health_kpis(crawl_df)

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric(
        "Page Success Rate",
        format_pct(kpis["page_success_rate"]),
        delta=slo_badge(
            kpis["page_success_rate"],
            good_threshold=0.98,
            warn_threshold=0.95,
            higher_is_better=True,
        ),
        delta_color="off",
    )
    c2.metric(
        "Avg Coverage Rate",
        format_pct(kpis["avg_coverage_rate"]),
        delta=slo_badge(
            kpis["avg_coverage_rate"],
            good_threshold=0.95,
            warn_threshold=0.90,
            higher_is_better=True,
        ),
        delta_color="off",
    )
    c3.metric(
        "DLQ Rate",
        format_pct(kpis["dlq_rate"], decimals=2),
        delta=slo_badge(
            kpis["dlq_rate"],
            good_threshold=0.01,
            warn_threshold=0.02,
            higher_is_better=False,
        ),
        delta_color="off",
    )
    drifts = kpis["total_schema_drifts"]
    c4.metric(
        "Total Schema Drifts",
        format_int(drifts),
        delta="🟢 0 drift" if drifts == 0 else "🔴 Phát hiện drift",
        delta_color="off",
    )
    c5.metric(
        "Avg Latency",
        format_ms(kpis["avg_latency_ms"]),
        delta=f"Runs OK: {kpis['successful_runs']}/{kpis['total_runs']}",
        delta_color="off",
    )

    left_col, right_col = st.columns(2)
    with left_col:
        st.subheader("Heatmap độ phủ (`avg_coverage_rate`)")
        heat_df = crawl_df.copy()
        heat_df["avg_coverage_rate"] = pd.to_numeric(heat_df["avg_coverage_rate"], errors="coerce")
        heat_df["coverage_label"] = heat_df["avg_coverage_rate"].map(
            lambda v: format_pct(v, decimals=1)
        )
        base = alt.Chart(heat_df).encode(
            x=alt.X("snapshot_date:N", title="Ngày snapshot"),
            y=alt.Y("category_name:N", title=None),
        )
        rects = base.mark_rect().encode(
            color=alt.Color(
                "avg_coverage_rate:Q",
                title="Coverage",
                scale=alt.Scale(
                    domain=[0.70, 0.90, 0.95, 1.0],
                    range=[
                        STATUS_COLORS["critical"],
                        STATUS_COLORS["warning"],
                        "#8AB17D",
                        STATUS_COLORS["healthy"],
                    ],
                ),
            ),
            tooltip=[
                alt.Tooltip("snapshot_date:N", title="Ngày"),
                alt.Tooltip("category_name:N", title="Danh mục"),
                alt.Tooltip("avg_coverage_rate:Q", title="Coverage TB", format=".1%"),
                alt.Tooltip("min_coverage_rate:Q", title="Coverage Min", format=".1%"),
                alt.Tooltip("page_success_rate:Q", title="Page Success", format=".1%"),
            ],
        )
        text = base.mark_text(baseline="middle", fontSize=11).encode(
            text="coverage_label:N",
            color=alt.value("#111111"),
        )
        render_altair_chart(style_altair_chart(rects + text, height=300))

    with right_col:
        st.subheader("Độ trễ phản hồi API (`avg_latency_ms`)")
        lat_df = crawl_df.copy()
        lat_df["avg_latency_ms"] = pd.to_numeric(lat_df["avg_latency_ms"], errors="coerce")
        lat_chart = (
            alt.Chart(lat_df)
            .mark_bar(color=STATUS_COLORS["primary"], cornerRadiusEnd=4)
            .encode(
                x=alt.X("mean(avg_latency_ms):Q", title="Latency trung bình (ms)"),
                y=alt.Y("category_name:N", sort="-x", title=None),
                tooltip=[
                    alt.Tooltip("category_name:N", title="Danh mục"),
                    alt.Tooltip("mean(avg_latency_ms):Q", title="Latency TB (ms)", format=",.0f"),
                    alt.Tooltip("sum(total_items_collected):Q", title="Tổng items", format=","),
                ],
            )
        )
        render_altair_chart(style_altair_chart(lat_chart, height=300))

    st.subheader("Bảng chi tiết `mart_crawl_health`")
    table_df = crawl_df.copy()
    table_df["page_success_pct"] = (
        pd.to_numeric(table_df["page_success_rate"], errors="coerce") * 100.0
    )
    table_df["avg_coverage_pct"] = (
        pd.to_numeric(table_df["avg_coverage_rate"], errors="coerce") * 100.0
    )
    table_df["dlq_pct"] = pd.to_numeric(table_df["dlq_rate"], errors="coerce") * 100.0
    latest_ts = pd.to_datetime(table_df["latest_crawled_at"], errors="coerce", utc=True)
    table_df["latest_crawled_vn"] = latest_ts.dt.tz_convert("Asia/Ho_Chi_Minh").dt.strftime(
        "%Y-%m-%d %H:%M:%S"
    ).fillna("n/a")

    render_dataframe(
        table_df[
            [
                "snapshot_date",
                "category_id",
                "category_name",
                "successful_runs",
                "total_runs",
                "page_success_pct",
                "avg_coverage_pct",
                "total_items_collected",
                "total_rejected_records",
                "dlq_pct",
                "total_schema_drifts",
                "avg_latency_ms",
                "latest_crawled_vn",
            ]
        ],
        hide_index=True,
        column_config={
            "snapshot_date": st.column_config.TextColumn("Ngày"),
            "category_id": st.column_config.TextColumn("Mã DM"),
            "category_name": st.column_config.TextColumn("Danh mục"),
            "successful_runs": st.column_config.NumberColumn("Runs OK", format="%d"),
            "total_runs": st.column_config.NumberColumn("Tổng Runs", format="%d"),
            "page_success_pct": st.column_config.NumberColumn("Page OK (%)", format="%.1f%%"),
            "avg_coverage_pct": st.column_config.NumberColumn("Coverage (%)", format="%.1f%%"),
            "total_items_collected": st.column_config.NumberColumn("Items", format="%d"),
            "total_rejected_records": st.column_config.NumberColumn("DLQ", format="%d"),
            "dlq_pct": st.column_config.NumberColumn("DLQ (%)", format="%.2f%%"),
            "total_schema_drifts": st.column_config.NumberColumn("Drifts", format="%d"),
            "avg_latency_ms": st.column_config.NumberColumn("Latency (ms)", format="%.0f"),
            "latest_crawled_vn": st.column_config.TextColumn("Lần crawl cuối (VN)"),
        },
    )

    return [crawl_res]
