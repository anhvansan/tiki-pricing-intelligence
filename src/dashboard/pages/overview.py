"""Page 1 — Overview: SKU coverage, price distribution, and price change events."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from src.dashboard.queries import (
    QueryResult,
    compute_overview_kpis,
    enrich_category_names,
    filter_dashboard_df,
    load_overview_products,
    load_price_change_events,
    summarize_by_category,
    summarize_by_seller_group,
)
from src.dashboard.theme import (
    SELLER_GROUP_COLORS,
    STATUS_COLORS,
    format_int,
    format_pct,
    format_vnd,
    render_altair_chart,
    render_dataframe,
    style_altair_chart,
)


def render_overview_page(filters: dict[str, Any]) -> list[QueryResult]:
    """Render Page 1 (Overview) and return executed `QueryResult` metadata."""
    start_date: str = filters["start_date"]
    end_date: str = filters["end_date"]
    category_ids: list[str] = filters["category_ids"]
    seller_groups: list[str] = filters["seller_groups"]
    category_map: dict[str, str] = filters["category_map"]

    st.title("Tổng quan giá & danh mục (Overview)")
    st.caption(
        f"Khoảng ngày dữ liệu: `{start_date}` ➔ `{end_date}` · "
        "Nguồn: `fct_product_daily` & `int_price_change_events`"
    )

    products_res = load_overview_products(start_date, end_date)
    events_res = load_price_change_events(start_date, end_date)

    products_df = enrich_category_names(
        filter_dashboard_df(
            products_res.df,
            category_ids=category_ids,
            seller_groups=seller_groups,
        ),
        category_map,
    )
    events_df = enrich_category_names(
        filter_dashboard_df(
            events_res.df,
            category_ids=category_ids,
            seller_groups=seller_groups,
        ),
        category_map,
    )

    if products_df.empty:
        st.info(
            "Không có dữ liệu sản phẩm khớp với bộ lọc hiện tại. "
            "Hãy kiểm tra lại khoảng ngày, danh mục hoặc nhóm gian hàng ở thanh bên trái."
        )
        return [products_res, events_res]

    kpis = compute_overview_kpis(products_df, events_df)
    latest_date = kpis["latest_snapshot_date"] or end_date

    st.caption(f"Snapshot gần nhất trong bộ lọc: `{latest_date}`")
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Tổng số SKU", format_int(kpis["total_skus"]))
    col2.metric(
        "Giá bán trung bình",
        format_vnd(kpis["avg_price"]),
        delta=f"Trung vị: {format_vnd(kpis['median_price'])}",
        delta_color="off",
    )
    col3.metric("Tỷ lệ đang giảm giá (≥10%)", format_pct(kpis["promo_share"]))
    col4.metric(
        "Sự kiện biến động giá",
        format_int(kpis["price_change_count"]),
        delta=(
            f"Giảm: {kpis['price_drop_count']} · Tăng: {kpis['price_increase_count']}"
        ),
        delta_color="off",
    )

    cat_summary = summarize_by_category(products_df)
    seller_summary = summarize_by_seller_group(products_df)

    left_col, right_col = st.columns(2)
    with left_col:
        st.subheader("Phân bổ SKU theo danh mục")
        if cat_summary.empty:
            st.info("Chưa có dữ liệu phân bổ danh mục.")
        else:
            cat_chart = (
                alt.Chart(cat_summary)
                .mark_bar(color=STATUS_COLORS["primary"], cornerRadiusEnd=4)
                .encode(
                    x=alt.X("sku_count:Q", title="Số SKU (ngày gần nhất)"),
                    y=alt.Y("category_name:N", sort="-x", title=None),
                    tooltip=[
                        alt.Tooltip("category_id:N", title="Mã DM"),
                        alt.Tooltip("category_name:N", title="Danh mục"),
                        alt.Tooltip("sku_count:Q", title="Số SKU", format=","),
                        alt.Tooltip("avg_price:Q", title="Giá TB (VND)", format=",.0f"),
                        alt.Tooltip("avg_discount_depth:Q", title="Giảm TB", format=".1%"),
                    ],
                )
            )
            render_altair_chart(style_altair_chart(cat_chart, height=300))

    with right_col:
        st.subheader("Phân bổ theo nhóm gian hàng (`seller_group`)")
        if seller_summary.empty:
            st.info("Chưa có dữ liệu phân bổ nhóm gian hàng.")
        else:
            seller_chart = (
                alt.Chart(seller_summary)
                .mark_bar(cornerRadiusEnd=4)
                .encode(
                    x=alt.X("sku_count:Q", title="Số SKU (ngày gần nhất)"),
                    y=alt.Y(
                        "seller_group:N",
                        sort=list(SELLER_GROUP_COLORS.keys()),
                        title=None,
                    ),
                    color=alt.Color(
                        "seller_group:N",
                        scale=alt.Scale(
                            domain=list(SELLER_GROUP_COLORS.keys()),
                            range=list(SELLER_GROUP_COLORS.values()),
                        ),
                        legend=None,
                    ),
                    tooltip=[
                        alt.Tooltip("seller_group:N", title="Nhóm gian hàng"),
                        alt.Tooltip("sku_count:Q", title="Số SKU", format=","),
                        alt.Tooltip("sku_share:Q", title="Tỷ trọng", format=".1%"),
                        alt.Tooltip("avg_price:Q", title="Giá TB (VND)", format=",.0f"),
                        alt.Tooltip("promo_rate:Q", title="Tỷ lệ giảm ≥10%", format=".1%"),
                    ],
                )
            )
            render_altair_chart(style_altair_chart(seller_chart, height=300))

    st.subheader("Chi tiết giá theo Danh mục & Nhóm gian hàng")
    tbl_col1, tbl_col2 = st.columns(2)
    with tbl_col1:
        cat_display = cat_summary.copy()
        cat_display["avg_discount_pct"] = pd.to_numeric(
            cat_display["avg_discount_depth"], errors="coerce"
        ) * 100.0
        render_dataframe(
            cat_display[
                [
                    "category_id",
                    "category_name",
                    "sku_count",
                    "avg_price",
                    "median_price",
                    "avg_discount_pct",
                ]
            ],
            hide_index=True,
            column_config={
                "category_id": st.column_config.TextColumn("Mã DM"),
                "category_name": st.column_config.TextColumn("Danh mục"),
                "sku_count": st.column_config.NumberColumn("Số SKU", format="%d"),
                "avg_price": st.column_config.NumberColumn("Giá TB (₫)", format="%,.0f"),
                "median_price": st.column_config.NumberColumn("Trung vị (₫)", format="%,.0f"),
                "avg_discount_pct": st.column_config.NumberColumn("Giảm TB (%)", format="%.1f%%"),
            },
        )
    with tbl_col2:
        seller_display = seller_summary.copy()
        seller_display["sku_share_pct"] = pd.to_numeric(
            seller_display["sku_share"], errors="coerce"
        ) * 100.0
        seller_display["promo_rate_pct"] = pd.to_numeric(
            seller_display["promo_rate"], errors="coerce"
        ) * 100.0
        render_dataframe(
            seller_display[
                ["seller_group", "sku_count", "sku_share_pct", "avg_price", "promo_rate_pct"]
            ],
            hide_index=True,
            column_config={
                "seller_group": st.column_config.TextColumn("Nhóm gian hàng"),
                "sku_count": st.column_config.NumberColumn("Số SKU", format="%d"),
                "sku_share_pct": st.column_config.NumberColumn("Tỷ trọng (%)", format="%.1f%%"),
                "avg_price": st.column_config.NumberColumn("Giá TB (₫)", format="%,.0f"),
                "promo_rate_pct": st.column_config.NumberColumn("Tỷ lệ sale (%)", format="%.1f%%"),
            },
        )

    st.subheader("Bảng biến động giá (`int_price_change_events`)")
    if events_df.empty:
        st.info(
            "Chưa ghi nhận sự kiện đổi giá nào trong khoảng ngày đã chọn. "
            "Khi hệ thống tích lũy từ 2 ngày snapshot trở lên và có SKU thay đổi giá, "
            "bảng biến động sẽ hiển thị tại đây."
        )
    else:
        direction_filter = st.radio(
            "Lọc chiều biến động giá",
            options=["Tất cả", "DOWN", "UP"],
            horizontal=True,
        )
        display_events = events_df.copy()
        if direction_filter != "Tất cả":
            display_events = display_events[display_events["direction"] == direction_filter].copy()

        if display_events.empty:
            st.info(f"Không có sự kiện đổi giá chiều `{direction_filter}` trong bộ lọc hiện tại.")
        else:
            display_events["price_change_pct_100"] = (
                pd.to_numeric(display_events["price_change_pct"], errors="coerce") * 100.0
            )
            render_dataframe(
                display_events[
                    [
                        "snapshot_date",
                        "prev_snapshot_date",
                        "product_id",
                        "name",
                        "category_name",
                        "seller_group",
                        "direction",
                        "prev_price",
                        "new_price",
                        "price_change_vnd",
                        "price_change_pct_100",
                    ]
                ],
                hide_index=True,
                column_config={
                    "snapshot_date": st.column_config.TextColumn("Ngày mới"),
                    "prev_snapshot_date": st.column_config.TextColumn("Ngày trước"),
                    "product_id": st.column_config.NumberColumn("Product ID", format="%d"),
                    "name": st.column_config.TextColumn("Tên sản phẩm", width="large"),
                    "category_name": st.column_config.TextColumn("Danh mục"),
                    "seller_group": st.column_config.TextColumn("Gian hàng"),
                    "direction": st.column_config.TextColumn("Chiều"),
                    "prev_price": st.column_config.NumberColumn("Giá cũ (₫)", format="%,.0f"),
                    "new_price": st.column_config.NumberColumn("Giá mới (₫)", format="%,.0f"),
                    "price_change_vnd": st.column_config.NumberColumn(
                        "Chênh lệch (₫)", format="%+,.0f"
                    ),
                    "price_change_pct_100": st.column_config.NumberColumn(
                        "Biến động (%)", format="%+.1f%%"
                    ),
                },
            )

    return [products_res, events_res]
