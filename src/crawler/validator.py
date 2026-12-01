"""Pydantic Data Contract (`tiki_listing.v1`) and Dead Letter Queue router."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field, ValidationError

from src.common.hashing import compute_price_promo_hash

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
FLASH_DEAL_BADGE_CODES = frozenset({"flash_sale", "flash_deal", "text_deal"})


class TikiListingV1(BaseModel):
    """Validated record conforming to the `tiki_listing.v1` Data Contract."""

    product_id: int = Field(gt=0)
    seller_product_id: int | None = None
    sku: str | None = None
    master_product_sku: str | None = None
    name: str
    brand_name: str | None = None
    category_id: str
    primary_category_path: str | None = None
    price: int = Field(ge=0)
    original_price: int = Field(ge=0)
    discount_rate: int = Field(ge=0, le=100)
    is_flash_deal: bool = False
    quantity_sold_value: int | None = Field(default=None, ge=0)
    rating_average: float | None = Field(default=None, ge=0.0, le=5.0)
    review_count: int = Field(default=0, ge=0)
    availability: bool
    position: int | None = Field(default=None, ge=1)
    is_ad: bool = False
    seller_id: int | None = None
    seller_type: str | None = None
    tiki_verified: bool = False
    seller_group: Literal["Tiki Trading", "Verified Store", "Marketplace"]
    origin: str | None = None
    sort_mode: str = "top_seller"
    crawled_at: datetime
    snapshot_date: date
    run_slot: str
    request_id: str | None = None
    price_promo_hash: str


class RejectedRecord(BaseModel):
    """Dead Letter Queue record capturing contract violations."""

    error_type: str
    error_detail: str
    raw_payload: Any
    category_id: str
    run_slot: str
    crawled_at: datetime


def to_vn_snapshot_date(crawled_at: datetime) -> date:
    """Convert UTC/aware `crawled_at` timestamp to Vietnam `snapshot_date` (R8)."""
    aware = crawled_at if crawled_at.tzinfo is not None else crawled_at.replace(tzinfo=UTC)
    return aware.astimezone(VN_TZ).date()


def _first_impression_metadata(raw_item: Mapping[str, Any]) -> dict[str, Any]:
    """Safely extract `impression_info[0].metadata`, guarding against null or empty lists."""
    impressions = raw_item.get("impression_info")
    if not isinstance(impressions, list) or not impressions:
        return {}
    first = impressions[0]
    if not isinstance(first, Mapping):
        return {}
    meta = first.get("metadata")
    return dict(meta) if isinstance(meta, Mapping) else {}


def resolve_seller_group(
    seller_id: int | None,
    tiki_verified: bool,
) -> Literal["Tiki Trading", "Verified Store", "Marketplace"]:
    """Classify seller into `Tiki Trading`, `Verified Store`, or `Marketplace` (ADR-004)."""
    if seller_id == 1:
        return "Tiki Trading"
    if tiki_verified:
        return "Verified Store"
    return "Marketplace"


def _extract_quantity_sold(value: Any) -> Any:
    if isinstance(value, Mapping):
        return value.get("value")
    return value


def _extract_is_flash_deal(raw_item: Mapping[str, Any]) -> bool:
    badges = raw_item.get("badges_new")
    if not isinstance(badges, list):
        return False
    return any(
        isinstance(b, Mapping) and b.get("code") in FLASH_DEAL_BADGE_CODES
        for b in badges
    )


def _extract_is_ad(raw_item: Mapping[str, Any], imp_meta: Mapping[str, Any]) -> bool:
    if raw_item.get("advertisement"):
        return True
    if raw_item.get("is_ad"):
        return True
    return bool(imp_meta.get("is_ad"))


def classify_validation_error(exc: ValidationError) -> str:
    """Map Pydantic ValidationError into canonical DLQ `error_type` codes."""
    for err in exc.errors():
        loc = err.get("loc", ())
        field = str(loc[0]) if loc else ""
        err_type = err.get("type", "")
        if field == "product_id":
            return "missing_id"
        if field == "price" and err_type == "greater_than_equal":
            return "negative_price"
        if field == "discount_rate" and err_type in {"greater_than_equal", "less_than_equal"}:
            return "invalid_discount_rate"
        if field == "rating_average" and err_type in {"greater_than_equal", "less_than_equal"}:
            return "invalid_rating"
    return "type_mismatch"


def _build_candidate(
    raw_item: Mapping[str, Any],
    *,
    category_id: str,
    crawled_at: datetime,
    snapshot_date: date,
    run_slot: str,
    sort_mode: str,
    fallback_position: int,
) -> dict[str, Any]:
    imp_meta = _first_impression_metadata(raw_item)
    tiki_verified = bool(imp_meta.get("tiki_verified") or imp_meta.get("is_official_store"))
    raw_seller_id = raw_item.get("seller_id")
    seller_id_int = raw_seller_id if isinstance(raw_seller_id, int) else None
    is_flash_deal = _extract_is_flash_deal(raw_item)
    is_ad = _extract_is_ad(raw_item, imp_meta)

    raw_price = raw_item.get("price")
    raw_orig_price = raw_item.get("original_price")
    raw_discount = raw_item.get("discount_rate", 0)
    raw_avail = raw_item.get("availability", False)

    position = imp_meta.get("position") or fallback_position
    request_id = imp_meta.get("request_id")

    price_promo_hash = (
        compute_price_promo_hash(
            price=raw_price,
            original_price=raw_orig_price,
            discount_rate=raw_discount,
            is_flash_deal=is_flash_deal,
            availability=bool(raw_avail),
        )
        if isinstance(raw_price, int)
        and not isinstance(raw_price, bool)
        and isinstance(raw_orig_price, int)
        and not isinstance(raw_orig_price, bool)
        and isinstance(raw_discount, int)
        and not isinstance(raw_discount, bool)
        else ""
    )

    return {
        "product_id": raw_item.get("id"),
        "seller_product_id": raw_item.get("seller_product_id"),
        "sku": raw_item.get("sku"),
        "master_product_sku": raw_item.get("master_product_sku"),
        "name": raw_item.get("name"),
        "brand_name": raw_item.get("brand_name"),
        "category_id": category_id,
        "primary_category_path": raw_item.get("primary_category_path"),
        "price": raw_price,
        "original_price": raw_orig_price,
        "discount_rate": raw_discount,
        "is_flash_deal": is_flash_deal,
        "quantity_sold_value": _extract_quantity_sold(raw_item.get("quantity_sold")),
        "rating_average": raw_item.get("rating_average"),
        "review_count": raw_item.get("review_count", 0),
        "availability": bool(raw_avail) if isinstance(raw_avail, (bool, int)) else raw_avail,
        "position": position,
        "is_ad": is_ad,
        "seller_id": raw_seller_id,
        "seller_type": raw_item.get("seller_type"),
        "tiki_verified": tiki_verified,
        "seller_group": resolve_seller_group(seller_id_int, tiki_verified),
        "origin": raw_item.get("origin"),
        "sort_mode": sort_mode,
        "crawled_at": crawled_at,
        "snapshot_date": snapshot_date,
        "run_slot": run_slot,
        "request_id": str(request_id) if request_id is not None else None,
        "price_promo_hash": price_promo_hash,
    }


def validate_listings(
    raw_items: Sequence[Any],
    *,
    category_id: str,
    crawled_at: datetime,
    run_slot: str,
    sort_mode: str = "top_seller",
) -> tuple[list[TikiListingV1], list[RejectedRecord]]:
    """Validate raw listing items against `TikiListingV1` and route failures to DLQ."""
    valid: list[TikiListingV1] = []
    rejected: list[RejectedRecord] = []
    snapshot_date = to_vn_snapshot_date(crawled_at)

    for idx, raw_item in enumerate(raw_items, start=1):
        if not isinstance(raw_item, Mapping):
            rejected.append(
                RejectedRecord(
                    error_type="corrupt_json",
                    error_detail=f"Expected mapping item, got {type(raw_item).__name__}",
                    raw_payload=raw_item,
                    category_id=category_id,
                    run_slot=run_slot,
                    crawled_at=crawled_at,
                )
            )
            continue

        if raw_item.get("id") is None:
            rejected.append(
                RejectedRecord(
                    error_type="missing_id",
                    error_detail="Field 'id' is missing or null",
                    raw_payload=dict(raw_item),
                    category_id=category_id,
                    run_slot=run_slot,
                    crawled_at=crawled_at,
                )
            )
            continue

        candidate = _build_candidate(
            raw_item,
            category_id=category_id,
            crawled_at=crawled_at,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
            sort_mode=sort_mode,
            fallback_position=idx,
        )
        try:
            valid.append(TikiListingV1.model_validate(candidate, strict=False))
        except ValidationError as exc:
            rejected.append(
                RejectedRecord(
                    error_type=classify_validation_error(exc),
                    error_detail=str(exc),
                    raw_payload=dict(raw_item),
                    category_id=category_id,
                    run_slot=run_slot,
                    crawled_at=crawled_at,
                )
            )

    return valid, rejected
