"""Unit tests for `src.common.hashing` and `src.crawler.validator`."""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

from src.common.hashing import compute_price_promo_hash
from src.crawler.validator import validate_listings

FIXTURE_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "page_001.json"


def _load_fixture_items() -> list[dict]:
    payload = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    return payload["data"]


def test_price_promo_hash_determinism_and_sensitivity() -> None:
    """Hash should be deterministic and change when price or flash deal changes."""
    h1 = compute_price_promo_hash(
        price=100_000,
        original_price=150_000,
        discount_rate=33,
        is_flash_deal=False,
        availability=True,
    )
    h2 = compute_price_promo_hash(
        price=100_000,
        original_price=150_000,
        discount_rate=33,
        is_flash_deal=False,
        availability=True,
    )
    h3 = compute_price_promo_hash(
        price=99_000,
        original_price=150_000,
        discount_rate=34,
        is_flash_deal=False,
        availability=True,
    )
    h4 = compute_price_promo_hash(
        price=100_000,
        original_price=150_000,
        discount_rate=33,
        is_flash_deal=True,
        availability=True,
    )

    assert len(h1) == 64
    assert h1 == h2
    assert h1 != h3
    assert h1 != h4


def test_validate_fixture_page_001_all_valid_and_vn_timezone() -> None:
    """All 40 items from `page_001.json` should pass and convert UTC -> Asia/Ho_Chi_Minh."""
    items = _load_fixture_items()
    # 18:00 UTC on Dec 1 == 01:00 ICT on Dec 2 (must cross midnight into Dec 2)
    crawled_at = datetime(2026, 12, 1, 18, 0, 0, tzinfo=UTC)

    valid, rejected = validate_listings(
        items,
        category_id="1789",
        crawled_at=crawled_at,
        run_slot="daily",
        sort_mode="top_seller",
    )

    assert len(valid) == 40
    assert rejected == []
    assert all(rec.snapshot_date == date(2026, 12, 2) for rec in valid)

    groups = Counter(rec.seller_group for rec in valid)
    assert groups["Tiki Trading"] == 14
    assert groups["Verified Store"] == 7
    assert groups["Marketplace"] == 19


def test_impression_info_null_or_empty_is_safe() -> None:
    """Missing, null, or empty `impression_info` must not crash validation."""
    base = dict(_load_fixture_items()[0])
    item_null = {**base, "seller_id": 999999, "impression_info": None}
    item_empty = {**base, "seller_id": 999999, "impression_info": []}
    crawled_at = datetime(2026, 12, 1, 8, 30, 0, tzinfo=UTC)

    valid, rejected = validate_listings(
        [item_null, item_empty],
        category_id="1789",
        crawled_at=crawled_at,
        run_slot="daily",
    )

    assert len(valid) == 2
    assert rejected == []
    assert all(rec.tiki_verified is False for rec in valid)
    assert all(rec.seller_group == "Marketplace" for rec in valid)


def test_validate_listings_routes_violations_to_dlq() -> None:
    """Contract violations should be isolated into `rejected` with canonical error types."""
    base = dict(_load_fixture_items()[0])
    crawled_at = datetime(2026, 12, 1, 8, 30, 0, tzinfo=UTC)

    missing_id = {k: v for k, v in base.items() if k != "id"}
    negative_price = {**base, "price": -100}
    bad_discount = {**base, "discount_rate": 120}
    bad_rating = {**base, "rating_average": 5.5}
    bad_type = {**base, "price": "not-an-int"}
    corrupt_item = "not-a-json-object"

    valid, rejected = validate_listings(
        [base, missing_id, negative_price, bad_discount, bad_rating, bad_type, corrupt_item],
        category_id="1789",
        crawled_at=crawled_at,
        run_slot="daily",
    )

    assert len(valid) == 1
    assert [r.error_type for r in rejected] == [
        "missing_id",
        "negative_price",
        "invalid_discount_rate",
        "invalid_rating",
        "type_mismatch",
        "corrupt_json",
    ]
