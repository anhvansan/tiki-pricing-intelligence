"""Unit tests for pure helper functions in `scripts.check_gcp_connection`."""

from __future__ import annotations

from scripts.check_gcp_connection import (
    normalize_location,
    regions_match,
    resolve_credentials_path,
)
from src.common.config import PROJECT_ROOT


def test_normalize_location() -> None:
    """Location strings should be trimmed and lowercased."""
    assert normalize_location("  ASIA-SOUTHEAST1 ") == "asia-southeast1"


def test_regions_match() -> None:
    """Region comparison should be case-insensitive and detect mismatches."""
    assert regions_match("ASIA-SOUTHEAST1", "asia-southeast1") is True
    assert regions_match("US", "asia-southeast1") is False


def test_resolve_credentials_path_relative() -> None:
    """Relative credential paths should resolve under PROJECT_ROOT."""
    resolved = resolve_credentials_path("secrets/gcp_sa.json")
    assert resolved == PROJECT_ROOT / "secrets" / "gcp_sa.json"
