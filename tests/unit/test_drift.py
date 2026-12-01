"""Unit tests for `src.crawler.drift`."""

from __future__ import annotations

import json
from pathlib import Path

from src.crawler.drift import detect_schema_drift

FIXTURE_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "page_001.json"


def _load_fixture_items() -> list[dict]:
    payload = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    return payload["data"]


def test_no_drift_on_fixture_page_001() -> None:
    """Baseline schema should match `tests/fixtures/page_001.json` with zero drift."""
    items = _load_fixture_items()
    report = detect_schema_drift(items)

    assert report.has_drift is False
    assert report.drift_count == 0
    assert report.added_fields == []
    assert report.removed_fields == []
    assert report.type_changed_fields == {}


def test_detects_added_removed_and_type_changed_fields() -> None:
    """Detector should catch added keys, removed keys, and unexpected field types."""
    items = _load_fixture_items()
    mutated = []
    for item in items:
        copy = {k: v for k, v in item.items() if k != "url_review"}
        copy["new_promo_tag"] = "flash"
        mutated.append(copy)
    mutated[0]["price"] = "100000"

    report = detect_schema_drift(mutated)

    assert report.has_drift is True
    assert report.added_fields == ["new_promo_tag"]
    assert report.removed_fields == ["url_review"]
    assert "price" in report.type_changed_fields
    assert report.type_changed_fields["price"]["unexpected"] == ["str"]
    assert report.drift_count == 3
