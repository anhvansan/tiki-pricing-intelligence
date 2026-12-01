"""Schema Drift Detector comparing API responses against `tiki_listing.v1` baseline."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel

TIKI_LISTING_V1_BASELINE_SCHEMA: dict[str, tuple[str, ...]] = {
    "advertisement": ("dict",),
    "author_name": ("str",),
    "availability": ("int", "bool"),
    "badges": ("list",),
    "badges_new": ("list",),
    "badges_v3": ("list",),
    "book_cover": ("str",),
    "brand_name": ("str",),
    "bundle_deal": ("bool",),
    "discount": ("int",),
    "discount_rate": ("int",),
    "favourite_count": ("int",),
    "freegift_items": ("list",),
    "has_ebook": ("bool",),
    "id": ("int",),
    "impression_info": ("list",),
    "installment_info": ("dict",),
    "inventory": ("dict",),
    "inventory_status": ("str",),
    "is_flower": ("bool",),
    "is_gift_card": ("bool",),
    "is_visible": ("bool",),
    "list_price": ("int",),
    "name": ("str",),
    "option_color": ("list",),
    "order_count": ("int",),
    "original_price": ("int",),
    "price": ("int",),
    "primary_category_path": ("str",),
    "product_reco_score": ("int",),
    "productset_group_name": ("str",),
    "productset_id": ("int",),
    "quantity_sold": ("dict",),
    "rating_average": ("float", "int"),
    "review_count": ("int",),
    "salable_type": ("str",),
    "seller": ("dict",),
    "seller_id": ("int",),
    "seller_product_id": ("int",),
    "shippable": ("bool",),
    "short_description": ("str",),
    "sku": ("str",),
    "stock_item": ("dict",),
    "thumbnail_height": ("int",),
    "thumbnail_url": ("str",),
    "thumbnail_width": ("int",),
    "tiki_live": ("dict",),
    "type": ("str",),
    "url_attendant_input_form": ("str",),
    "url_key": ("str",),
    "url_path": ("str",),
    "url_review": ("str",),
    "visible_impression_info": ("dict",),
}


class DriftReport(BaseModel):
    """Summary of added, removed, and type-changed fields in raw API items."""

    added_fields: list[str]
    removed_fields: list[str]
    type_changed_fields: dict[str, dict[str, Any]]

    @property
    def drift_count(self) -> int:
        """Total number of drifted fields across all three categories."""
        return (
            len(self.added_fields)
            + len(self.removed_fields)
            + len(self.type_changed_fields)
        )

    @property
    def has_drift(self) -> bool:
        """Return True if any schema drift was detected."""
        return self.drift_count > 0


def detect_schema_drift(
    raw_items: Sequence[Mapping[str, Any]],
    baseline: Mapping[str, tuple[str, ...]] = TIKI_LISTING_V1_BASELINE_SCHEMA,
) -> DriftReport:
    """Compare observed JSON keys and non-null value types against `baseline`."""
    if not raw_items:
        return DriftReport(added_fields=[], removed_fields=[], type_changed_fields={})

    observed_keys: set[str] = set()
    observed_types: dict[str, set[str]] = defaultdict(set)

    for item in raw_items:
        if not isinstance(item, Mapping):
            continue
        for key, value in item.items():
            observed_keys.add(key)
            if value is not None:
                observed_types[key].add(type(value).__name__)

    baseline_keys = set(baseline.keys())
    added_fields = sorted(observed_keys - baseline_keys)
    removed_fields = sorted(baseline_keys - observed_keys)

    type_changed_fields: dict[str, dict[str, Any]] = {}
    for key in sorted(observed_keys & baseline_keys):
        allowed = set(baseline[key])
        actual = observed_types.get(key, set())
        unexpected = sorted(actual - allowed)
        if unexpected:
            type_changed_fields[key] = {
                "expected": sorted(allowed),
                "unexpected": unexpected,
            }

    return DriftReport(
        added_fields=added_fields,
        removed_fields=removed_fields,
        type_changed_fields=type_changed_fields,
    )
