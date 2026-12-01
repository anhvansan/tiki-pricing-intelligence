"""Offline unit tests for BigQuery cost benchmark helpers."""

from __future__ import annotations

from scripts.bq_cost_benchmark import compute_reduction_pct


def test_compute_reduction_pct() -> None:
    """Verify byte reduction percentage calculation and zero-baseline guard."""
    assert compute_reduction_pct(1_000_000, 100_000) == 90.0
    assert compute_reduction_pct(500_000, 500_000) == 0.0
    assert compute_reduction_pct(0, 100) == 0.0
    assert compute_reduction_pct(-1, 100) == 0.0
