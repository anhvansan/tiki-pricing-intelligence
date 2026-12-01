"""Pure hashing utilities for tracking price and promotion state changes."""

from __future__ import annotations

import hashlib


def compute_price_promo_hash(
    *,
    price: int,
    original_price: int,
    discount_rate: int,
    is_flash_deal: bool,
    availability: bool,
) -> str:
    """Compute a deterministic SHA-256 hash of price and promotion attributes."""
    payload = (
        f"{price}|{original_price}|{discount_rate}|"
        f"{int(bool(is_flash_deal))}|{int(bool(availability))}"
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
