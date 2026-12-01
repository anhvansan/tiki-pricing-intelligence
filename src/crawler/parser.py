"""Pure helper functions for parsing Tiki listing payloads and writing raw JSONL.gz."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

VN_TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")
_WSL_MOUNT_RE = re.compile(r"^/mnt/([a-zA-Z])/(.*)$")


def resolve_data_root(data_root: Path) -> Path:
    """Resolve WSL2 `/mnt/<drive>/...` paths to `<DRIVE>:/...` when running on Windows."""
    if os.name == "nt":
        match = _WSL_MOUNT_RE.match(data_root.as_posix())
        if match:
            drive = match.group(1).upper()
            rest = match.group(2)
            return Path(f"{drive}:/{rest}")
    return data_root


def compute_snapshot_date(crawled_at: datetime) -> str:
    """Convert `crawled_at` (UTC) to `YYYY-MM-DD` in `Asia/Ho_Chi_Minh` (R8)."""
    if crawled_at.tzinfo is None:
        crawled_at = crawled_at.replace(tzinfo=UTC)
    return crawled_at.astimezone(VN_TIMEZONE).date().isoformat()


def extract_items(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Safely extract listing objects from `payload['data']`."""
    data = payload.get("data")
    if not isinstance(data, list):
        return []
    return [item for item in data if isinstance(item, dict)]


def extract_paging(payload: Mapping[str, Any]) -> tuple[int, int]:
    """Return `(total, last_page)` from a Tiki listing response payload."""
    paging = payload.get("paging")
    if not isinstance(paging, Mapping):
        return 0, 0
    try:
        total = int(paging.get("total") or 0)
    except (TypeError, ValueError):
        total = 0
    try:
        last_page = int(paging.get("last_page") or 0)
    except (TypeError, ValueError):
        last_page = 0
    return total, last_page


def deduplicate_items(items: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate listing items by `id`, preserving first-seen order."""
    seen: set[Any] = set()
    unique: list[dict[str, Any]] = []
    for item in items:
        item_id = item.get("id")
        if item_id is not None:
            if item_id in seen:
                continue
            seen.add(item_id)
        unique.append(dict(item))
    return unique


def compute_coverage(
    unique_count: int,
    paging_total: int,
    max_pages: int,
    limit: int,
) -> tuple[int, float]:
    """Return `(expected_items, coverage_rate)` per Metric Catalog (Section 2.2)."""
    expected_items = min(paging_total, max_pages * limit)
    if expected_items <= 0:
        return 0, 0.0
    coverage_rate = round(unique_count / expected_items, 4)
    return expected_items, coverage_rate


def build_raw_output_dir(
    data_root: Path,
    category_id: str,
    snapshot_date: str,
    run_slot: str,
) -> Path:
    """Return raw partition directory `raw/category_id=.../snapshot_date=.../run_slot=...`."""
    return (
        data_root
        / "raw"
        / f"category_id={category_id}"
        / f"snapshot_date={snapshot_date}"
        / f"run_slot={run_slot}"
    )


def write_jsonl_gz(items: Iterable[dict[str, Any]], output_path: Path) -> tuple[int, str]:
    """Write raw item dicts as gzipped JSONL and return `(row_count, sha256_hex)`.

    Overwrites `output_path` for idempotency (R9).
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    row_count = 0
    with gzip.open(output_path, mode="wt", encoding="utf-8") as gz_file:
        for item in items:
            gz_file.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")))
            gz_file.write("\n")
            row_count += 1

    sha256 = hashlib.sha256()
    with output_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            sha256.update(chunk)
    return row_count, sha256.hexdigest()


def write_metadata(metadata: dict[str, Any], output_path: Path) -> None:
    """Write crawl run metadata as indented UTF-8 JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as fh:
        json.dump(metadata, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
