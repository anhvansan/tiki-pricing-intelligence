"""Page 2 — Promo Quality: Listed discount vs. Fake Promo detection (>= 14d history)."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from src.dashboard.queries import (
    QueryResult,
    compute_promo_kpis,
    enrich_category_names,
    filter_dashboard_df,
    load_promo_quality,
    select_deep_discount_products,
    summarize_promo_by_group,
)
from src.dashboard.theme import (
    SELLER_GROUP_COLORS,
    STATUS_COLORS,
    format_int,
    format_pct,
    render_altair_chart,
    render_dataframe,
    style_altair_chart,
)


def render_promo_quality_page(filters: dict[str, Any]) -> list[QueryResult]:
    """Render Page 2 (Promo Quality) and return executed `QueryResult` metadata."""
    start_date: str = filters["start_date"]
    end_date: str = filters["end_date"]
    category_ids: list[str] = filters["category_ids"]
    seller_groups: list[str] = filters["seller_groups"]
    category_map: dict[str, str] = filters["category_map"]

    st.title("Chất lượng khuyến mãi (Promo Quality)")
    st.caption(
        f"Khoảng ngày dữ liệu: `{start_date}` ➔ `{end_date}` · "
        "Nguồn: `mart_promo_quality`"
    )

    promo_res = load_promo_quality(start_date, end_date)
    promo_df = enrich_category_names(
        filter_dashboard_df(
            promo_res.df,
            category_ids=category_ids,
            seller_groups=seller_groups,
        ),
        category_map,
    )

    if promo_df.empty:
        st.info(
            "Không có dữ liệu khuyến mãi khớp với bộ lọc hiện tại. "
            "Hãy điều chỉnh khoảng ngày, danh mục hoặc nhóm gian hàng ở sidebar."
        )
        return [promo_res]

    kpis = compute_promo_kpis(promo_df)
    latest_date = kpis["latest_snapshot_date"] or end_date
    st.caption(f"Snapshot gần nhất trong bộ lọc: `{latest_date}`")

    if not kpis["has_any_sufficient_history"]:
        st.info(
            "**Lưu ý (Quy tắc R10 — Ngưỡng lịch sử 14 ngày):** Chỉ số giảm giá ảo "
            "(`is_fake_promo`) yêu cầu tối thiểu **14 ngày** lịch sử giá "
            "(`history_days_count >= 14`) để tính `reference_price_30d` đáng tin cậy. "
            f"Dữ liệu hiện tại mới đạt tối đa **{kpis['max_history_days']}/14 ngày**, "
            "nên hệ thống chủ động hiển thị `n/a` thay vì ép về `0%` hay báo lỗi."
        )

    col1, col2, col3, col4 = st.columns(4)
    col1.metric(
        "Tỷ lệ treo mác giảm giá",
        format_pct(kpis["promo_listed_rate"]),
        delta=f"{format_int(kpis['promo_listed_count'])} / {format_int(kpis['total_skus'])} SKU",
        delta_color="off",
    )
    col2.metric(
        "Độ sâu giảm giá TB (nhóm sale)",
        format_pct(kpis["avg_discount_depth_listed"]),
    )
    col3.metric(
        "Tỷ lệ giảm giá ảo (`is_fake_promo`)",
        format_pct(kpis["fake_promo_rate"]),
        delta=(
            f"Đủ ≥14d: {format_int(kpis['sufficient_history_count'])} SKU"
            if kpis["has_any_sufficient_history"]
            else f"Chờ đủ 14 ngày ({kpis['max_history_days']}/14)"
        ),
        delta_color="off",
    )
    col4.metric("Số SKU Flash Deal", format_int(kpis["flash_deal_count"]))

    cat_summary = summarize_promo_by_group(promo_df, "category_name")
    seller_summary = summarize_promo_by_group(promo_df, "seller_group")

    left_col, right_col = st.columns(2)
    with left_col:
        st.subheader("Tỷ lệ treo mác giảm giá theo danh mục")
        if cat_summary.empty:
            st.info("Chưa có dữ liệu danh mục.")
        else:
            cat_chart = (
                alt.Chart(cat_summary)
                .mark_bar(color=STATUS_COLORS["warning"], cornerRadiusEnd=4)
                .encode(
                    x=alt.X(
                        "promo_listed_rate:Q",
                        title="Tỷ lệ treo mác giảm giá (≥10%)",
                        axis=alt.Axis(format="%"),
                    ),
                    y=alt.Y("category_name:N", sort="-x", title=None),
                    tooltip=[
                        alt.Tooltip("category_name:N", title="Danh mục"),
                        alt.Tooltip("sku_count:Q", title="Số SKU", format=","),
                        alt.Tooltip("promo_listed_rate:Q", title="Tỷ lệ sale", format=".1%"),
                        alt.Tooltip("avg_discount_depth:Q", title="Độ sâu TB", format=".1%"),
                        alt.Tooltip("sufficient_history_count:Q", title="SKU đủ 14d", format=","),
                    ],
                )
            )
            render_altair_chart(style_altair_chart(cat_chart, height=300))

    with right_col:
        st.subheader("Tỷ lệ khuyến mãi theo nhóm gian hàng")
        if seller_summary.empty:
            st.info("Chưa có dữ liệu nhóm gian hàng.")
        else:
            seller_chart = (
                alt.Chart(seller_summary)
                .mark_bar(cornerRadiusEnd=4)
                .encode(
                    x=alt.X(
                        "promo_listed_rate:Q",
                        title="Tỷ lệ treo mác giảm giá (≥10%)",
                        axis=alt.Axis(format="%"),
                    ),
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
                        alt.Tooltip("promo_listed_rate:Q", title="Tỷ lệ sale", format=".1%"),
                        alt.Tooltip("avg_discount_depth:Q", title="Độ sâu TB", format=".1%"),
                        alt.Tooltip("sufficient_history_count:Q", title="SKU đủ 14d", format=","),
                    ],
                )
            )
            render_altair_chart(style_altair_chart(seller_chart, height=300))

    if kpis["has_any_sufficient_history"]:
        st.subheader("So sánh tỷ lệ giảm giá ảo theo nhóm gian hàng")
        fake_ready = seller_summary.dropna(subset=["fake_promo_rate"])
        if fake_ready.empty:
            st.info("Chưa có nhóm gian hàng nào đủ 14 ngày lịch sử.")
        else:
            fake_chart = (
                alt.Chart(fake_ready)
                .mark_bar(color=STATUS_COLORS["critical"], cornerRadiusEnd=4)
                .encode(
                    x=alt.X(
                        "fake_promo_rate:Q",
                        title="Tỷ lệ giảm giá ảo",
                        axis=alt.Axis(format="%"),
                    ),
                    y=alt.Y("seller_group:N", sort="-x", title=None),
                    tooltip=[
                        alt.Tooltip("seller_group:N", title="Nhóm gian hàng"),
                        alt.Tooltip("fake_promo_rate:Q", title="Tỷ lệ giảm giá ảo", format=".1%"),
                        alt.Tooltip("sufficient_history_count:Q", title="Mẫu đủ 14d", format=","),
                    ],
                )
            )
            render_altair_chart(style_altair_chart(fake_chart, height=240))

    st.subheader("Bảng chi tiết sản phẩm giảm giá sâu")
    min_pct = st.slider(
        "Ngưỡng giảm giá tối thiểu (%)",
        min_value=10,
        max_value=80,
        value=30,
        step=5,
        help="Lọc trực tiếp trên dữ liệu đã cache trong bộ nhớ (không tốn thêm BigQuery quota).",
    )
    deep_df = select_deep_discount_products(
        promo_df,
        min_discount_depth=min_pct / 100.0,
        top_n=100,
    )

    if deep_df.empty:
        st.info(f"Không có sản phẩm nào giảm giá từ {min_pct}% trở lên trong bộ lọc hiện tại.")
    else:
        display_df = deep_df.copy()
        display_df["discount_pct"] = pd.to_numeric(
            display_df["discount_depth"], errors="coerce"
        ) * 100.0
        render_dataframe(
            display_df[
                [
                    "product_id",
                    "name",
                    "brand_name",
                    "category_name",
                    "seller_group",
                    "price",
                    "original_price",
                    "discount_pct",
                    "is_flash_deal",
                    "history_days_count",
                    "reference_price_30d",
                    "fake_promo_status",
                ]
            ],
            hide_index=True,
            column_config={
                "product_id": st.column_config.NumberColumn("Product ID", format="%d"),
                "name": st.column_config.TextColumn("Tên sản phẩm", width="large"),
                "brand_name": st.column_config.TextColumn("Thương hiệu"),
                "category_name": st.column_config.TextColumn("Danh mục"),
                "seller_group": st.column_config.TextColumn("Gian hàng"),
                "price": st.column_config.NumberColumn("Giá bán (₫)", format="%,.0f"),
                "original_price": st.column_config.NumberColumn("Giá gốc (₫)", format="%,.0f"),
                "discount_pct": st.column_config.ProgressColumn(
                    "Mức giảm (%)",
                    format="%.1f%%",
                    min_value=0,
                    max_value=100,
                ),
                "is_flash_deal": st.column_config.CheckboxColumn("Flash Deal"),
                "history_days_count": st.column_config.NumberColumn("Ngày LS", format="%d"),
                "reference_price_30d": st.column_config.NumberColumn(
                    "Giá tham chiếu 30d (₫)", format="%,.0f"
                ),
                "fake_promo_status": st.column_config.TextColumn("Trạng thái giảm giá ảo"),
            },
        )

    return [promo_res]
