"""Streamlit Phase 1 MVP Dashboard entrypoint with shared sidebar filters and FinOps guardrails."""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import streamlit as st  # noqa: E402

from src.dashboard.pages.crawl_health import render_crawl_health_page  # noqa: E402
from src.dashboard.pages.overview import render_overview_page  # noqa: E402
from src.dashboard.pages.promo_quality import render_promo_quality_page  # noqa: E402
from src.dashboard.queries import (  # noqa: E402
    CACHE_TTL_SECONDS,
    SELLER_GROUPS,
    QueryResult,
    load_category_name_map,
    load_date_bounds,
)
from src.dashboard.theme import format_bytes  # noqa: E402

st.set_page_config(
    page_title="Tiki Price & Promotion Intelligence",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _build_sidebar_filters() -> dict[str, Any]:
    st.sidebar.title("Bộ lọc dữ liệu")

    try:
        min_date_str, max_date_str = load_date_bounds()
    except Exception as exc:
        st.error(
            "Không thể kết nối BigQuery để lấy phạm vi ngày snapshot. "
            "Hãy kiểm tra biến môi trường `.env` (`GCP_PROJECT_ID`, `BQ_DATASET_PREFIX`, "
            "`GOOGLE_APPLICATION_CREDENTIALS`) và file Service Account JSON trong `secrets/`."
        )
        st.exception(exc)
        st.stop()

    min_d = date.fromisoformat(min_date_str)
    max_d = date.fromisoformat(max_date_str)
    default_start = max(min_d, max_d - timedelta(days=6))

    selected_dates = st.sidebar.date_input(
        "Khoảng ngày (`snapshot_date`)",
        value=(default_start, max_d),
        min_value=min_d,
        max_value=max_d,
    )
    if isinstance(selected_dates, tuple) and len(selected_dates) == 2:
        start_d, end_d = selected_dates
    elif isinstance(selected_dates, tuple) and len(selected_dates) == 1:
        start_d = end_d = selected_dates[0]
    else:
        start_d = end_d = selected_dates

    if start_d > end_d:
        start_d, end_d = end_d, start_d

    category_map = load_category_name_map()
    all_cat_ids = list(category_map.keys())
    selected_cat_ids = st.sidebar.multiselect(
        "Danh mục (`category_id`)",
        options=all_cat_ids,
        default=all_cat_ids,
        format_func=lambda cid: f"{cid} — {category_map.get(cid, cid)}",
    )

    selected_sellers = st.sidebar.multiselect(
        "Nhóm gian hàng (`seller_group`)",
        options=list(SELLER_GROUPS),
        default=list(SELLER_GROUPS),
    )

    if st.sidebar.button("🔄 Xóa cache & tải lại BigQuery", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    return {
        "start_date": start_d.isoformat(),
        "end_date": end_d.isoformat(),
        "category_ids": selected_cat_ids,
        "seller_groups": selected_sellers,
        "category_map": category_map,
    }


def _render_finops_sidebar(results: list[QueryResult]) -> None:
    st.sidebar.divider()
    st.sidebar.subheader("BigQuery FinOps Telemetry")
    st.sidebar.caption(
        f"Cache TTL: `{CACHE_TTL_SECONDS}s` (1h). "
        "Đổi bộ lọc danh mục/gian hàng xử lý trên RAM, **0 bytes** quét thêm."
    )
    if not results:
        return
    total_bytes = sum(r.bytes_processed for r in results)
    total_ms = sum(r.query_ms for r in results)
    st.sidebar.markdown(
        f"- **Tổng bytes quét (lượt load gốc):** `{format_bytes(total_bytes)}`\n"
        f"- **Tổng thời gian query:** `{total_ms:,.0f} ms`"
    )
    for res in results:
        st.sidebar.caption(
            f"• `{res.query_name}`: {format_bytes(res.bytes_processed)} · "
            f"{res.query_ms:,.0f} ms · {len(res.df):,} dòng"
        )


def main() -> None:
    """Run the multipage Streamlit application."""
    filters = _build_sidebar_filters()
    executed_results: list[QueryResult] = []

    def page_overview() -> None:
        executed_results.extend(render_overview_page(filters))

    def page_promo() -> None:
        executed_results.extend(render_promo_quality_page(filters))

    def page_health() -> None:
        executed_results.extend(render_crawl_health_page(filters))

    pg = st.navigation(
        [
            st.Page(
                page_overview,
                title="Overview — Giá & Danh mục",
                icon="📈",
                url_path="overview",
                default=True,
            ),
            st.Page(
                page_promo,
                title="Promo Quality — Giảm giá ảo",
                icon="🏷️",
                url_path="promo-quality",
            ),
            st.Page(
                page_health,
                title="Crawl Health & Ops",
                icon="🩺",
                url_path="crawl-health",
            ),
        ]
    )
    pg.run()
    _render_finops_sidebar(executed_results)


if __name__ == "__main__":
    main()
