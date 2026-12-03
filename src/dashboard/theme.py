"""Shared Design System, semantic palette, formatting, and Altair/Streamlit helpers."""

from __future__ import annotations

import math
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

SELLER_GROUP_COLORS: dict[str, str] = {
    "Tiki Trading": "#1D3557",
    "Verified Store": "#2A9D8F",
    "Marketplace": "#8D99AE",
}

STATUS_COLORS: dict[str, str] = {
    "healthy": "#2A9D8F",
    "warning": "#F4A261",
    "critical": "#E63946",
    "neutral": "#8D99AE",
    "primary": "#1D3557",
}


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return isinstance(value, float) and math.isnan(value)


def format_vnd(value: float | int | None) -> str:
    """Format VND currency amount; return `'n/a'` when missing (R10)."""
    if _is_missing(value):
        return "n/a"
    return f"{int(round(float(value))):,} ₫"


def format_pct(value: float | None, decimals: int = 1) -> str:
    """Format ratio `[0.0, 1.0]` as percentage string; return `'n/a'` when missing."""
    if _is_missing(value):
        return "n/a"
    return f"{float(value) * 100:.{decimals}f}%"


def format_int(value: float | int | None) -> str:
    """Format integer count with thousands separator; return `'n/a'` when missing."""
    if _is_missing(value):
        return "n/a"
    return f"{int(round(float(value))):,}"


def format_ms(value: float | None) -> str:
    """Format millisecond duration; return `'n/a'` when missing."""
    if _is_missing(value):
        return "n/a"
    return f"{float(value):,.0f} ms"


def format_bytes(num_bytes: int | None) -> str:
    """Format byte count into human-readable B/KB/MB/GB string."""
    if _is_missing(num_bytes):
        return "n/a"
    size = float(max(0, int(num_bytes)))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(size)} B"
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} TB"


def slo_badge(
    value: float | None,
    *,
    good_threshold: float,
    warn_threshold: float,
    higher_is_better: bool = True,
) -> str:
    """Return a status badge string comparing `value` against SLO thresholds."""
    if _is_missing(value):
        return "⚪ n/a"
    num = float(value)
    if higher_is_better:
        if num >= good_threshold:
            return "🟢 Đạt SLO"
        if num >= warn_threshold:
            return "🟡 Cảnh báo"
        return "🔴 Vi phạm SLO"
    if num <= good_threshold:
        return "🟢 Đạt SLO"
    if num <= warn_threshold:
        return "🟡 Cảnh báo"
    return "🔴 Vi phạm SLO"


def style_altair_chart(chart: alt.Chart, *, height: int = 320) -> alt.Chart:
    """Apply clean decluttered layout rules to an Altair chart."""
    return (
        chart.properties(height=height)
        .configure_axis(grid=False, labelFontSize=11, titleFontSize=12)
        .configure_axisY(grid=True, gridOpacity=0.25)
        .configure_legend(orient="top", title=None)
        .configure_view(strokeWidth=0)
    )


def _supports_stretch_width() -> bool:
    parts: list[int] = []
    for raw in st.__version__.split(".")[:2]:
        digits = "".join(ch for ch in raw if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    return tuple(parts) >= (1, 50)


def render_dataframe(df: pd.DataFrame, **kwargs: Any) -> Any:
    """Render `st.dataframe` with version-compatible full-width stretching."""
    if _supports_stretch_width():
        return st.dataframe(df, width="stretch", **kwargs)
    return st.dataframe(df, use_container_width=True, **kwargs)


def render_altair_chart(chart: alt.Chart, **kwargs: Any) -> Any:
    """Render `st.altair_chart` with version-compatible full-width stretching."""
    if _supports_stretch_width():
        return st.altair_chart(chart, width="stretch", **kwargs)
    return st.altair_chart(chart, use_container_width=True, **kwargs)
