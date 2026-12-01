"""Validate raw `.jsonl.gz` partitions, route DLQ/drift, and write strict Snappy Parquet."""

from __future__ import annotations

import gzip
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.crawler.drift import DriftReport, detect_schema_drift
from src.crawler.validator import RejectedRecord, TikiListingV1, validate_listings

TIKI_LISTING_V1_ARROW_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=False),
        pa.field("seller_product_id", pa.int64(), nullable=True),
        pa.field("sku", pa.string(), nullable=True),
        pa.field("master_product_sku", pa.string(), nullable=True),
        pa.field("name", pa.string(), nullable=False),
        pa.field("brand_name", pa.string(), nullable=True),
        pa.field("category_id", pa.string(), nullable=False),
        pa.field("primary_category_path", pa.string(), nullable=True),
        pa.field("price", pa.int64(), nullable=False),
        pa.field("original_price", pa.int64(), nullable=False),
        pa.field("discount_rate", pa.int64(), nullable=False),
        pa.field("is_flash_deal", pa.bool_(), nullable=False),
        pa.field("quantity_sold_value", pa.int64(), nullable=True),
        pa.field("rating_average", pa.float64(), nullable=True),
        pa.field("review_count", pa.int64(), nullable=False),
        pa.field("availability", pa.bool_(), nullable=False),
        pa.field("position", pa.int64(), nullable=True),
        pa.field("is_ad", pa.bool_(), nullable=False),
        pa.field("seller_id", pa.int64(), nullable=True),
        pa.field("seller_type", pa.string(), nullable=True),
        pa.field("tiki_verified", pa.bool_(), nullable=False),
        pa.field("seller_group", pa.string(), nullable=False),
        pa.field("origin", pa.string(), nullable=True),
        pa.field("sort_mode", pa.string(), nullable=False),
        pa.field("crawled_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("snapshot_date", pa.date32(), nullable=False),
        pa.field("run_slot", pa.string(), nullable=False),
        pa.field("request_id", pa.string(), nullable=True),
        pa.field("price_promo_hash", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True)
class ProcessPartitionResult:
    """Summary of validating and converting one raw crawl partition."""

    run_id: str
    category_id: str
    snapshot_date: str
    run_slot: str
    raw_dir: Path
    raw_jsonl_path: Path
    metadata_path: Path
    parquet_path: Path
    rejected_path: Path | None
    drift_path: Path
    raw_count: int
    valid_count: int
    dedup_count: int
    rejected_count: int
    drift_count: int


def deduplicate_valid_records(records: Sequence[TikiListingV1]) -> list[TikiListingV1]:
    """Deduplicate validated records by `product_id`, keeping the smallest `position`."""
    best_by_id: dict[int, TikiListingV1] = {}
    for rec in records:
        existing = best_by_id.get(rec.product_id)
        if existing is None:
            best_by_id[rec.product_id] = rec
            continue
        rec_pos = rec.position if rec.position is not None else float("inf")
        cur_pos = existing.position if existing.position is not None else float("inf")
        if rec_pos < cur_pos:
            best_by_id[rec.product_id] = rec
    return list(best_by_id.values())


def records_to_arrow_table(records: Sequence[TikiListingV1]) -> pa.Table:
    """Convert `TikiListingV1` records to a `pyarrow.Table` matching the strict v1 schema."""
    columns: dict[str, pa.Array] = {}
    dumped = [rec.model_dump(mode="python") for rec in records]
    for arrow_field in TIKI_LISTING_V1_ARROW_SCHEMA:
        col_values = [row[arrow_field.name] for row in dumped]
        columns[arrow_field.name] = pa.array(col_values, type=arrow_field.type)
    return pa.table(columns, schema=TIKI_LISTING_V1_ARROW_SCHEMA)


def read_raw_jsonl_gz(jsonl_gz_path: Path) -> list[Any]:
    """Read `.jsonl.gz` line by line; preserve invalid JSON lines as strings for DLQ routing."""
    items: list[Any] = []
    with gzip.open(jsonl_gz_path, mode="rt", encoding="utf-8") as gz_fh:
        for line in gz_fh:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                items.append(json.loads(stripped))
            except json.JSONDecodeError:
                items.append(stripped)
    return items


def write_parquet(records: Sequence[TikiListingV1], output_path: Path) -> Path:
    """Write validated records as a Snappy-compressed Parquet file with strict schema."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    table = records_to_arrow_table(records)
    pq.write_table(table, output_path, compression="snappy")
    return output_path


def write_rejected_jsonl_gz(rejected: Sequence[RejectedRecord], output_path: Path) -> Path:
    """Write DLQ `RejectedRecord` items to gzipped JSONL."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(output_path, mode="wt", encoding="utf-8") as gz_fh:
        for rec in rejected:
            gz_fh.write(json.dumps(rec.model_dump(mode="json"), ensure_ascii=False))
            gz_fh.write("\n")
    return output_path


def write_drift_report(
    report: DriftReport,
    *,
    run_id: str,
    category_id: str,
    snapshot_date: str,
    run_slot: str,
    output_path: Path,
) -> Path:
    """Write schema drift inspection report as indented JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "run_id": run_id,
        "category_id": category_id,
        "snapshot_date": snapshot_date,
        "run_slot": run_slot,
        "drift_count": report.drift_count,
        "has_drift": report.has_drift,
        "added_fields": report.added_fields,
        "removed_fields": report.removed_fields,
        "type_changed_fields": report.type_changed_fields,
    }
    output_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return output_path


def _parse_partition_parts(raw_dir: Path) -> tuple[str, str, str]:
    """Extract `(category_id, snapshot_date, run_slot)` from Hive-style partition directory."""
    parts: dict[str, str] = {}
    for segment in raw_dir.parts[-3:]:
        if "=" in segment:
            key, val = segment.split("=", 1)
            parts[key] = val
    return (
        parts.get("category_id", "unknown"),
        parts.get("snapshot_date", datetime.now(UTC).date().isoformat()),
        parts.get("run_slot", "daily"),
    )


def process_raw_partition(raw_dir: Path, data_root: Path) -> ProcessPartitionResult:
    """Validate one raw partition and emit Parquet, optional DLQ, and drift report."""
    raw_jsonl_path = raw_dir / "listings.jsonl.gz"
    metadata_path = raw_dir / "_metadata.json"
    if not raw_jsonl_path.exists():
        raise FileNotFoundError(f"Raw JSONL.gz not found: {raw_jsonl_path}")

    meta: dict[str, Any] = {}
    if metadata_path.exists():
        meta = json.loads(metadata_path.read_text(encoding="utf-8"))

    dir_cat, dir_date, dir_slot = _parse_partition_parts(raw_dir)
    category_id = str(meta.get("category_id") or dir_cat)
    snapshot_date = str(meta.get("snapshot_date") or dir_date)
    run_slot = str(meta.get("run_slot") or dir_slot)
    sort_mode = str(meta.get("sort_mode") or "top_seller")
    run_id = str(meta.get("run_id") or f"{category_id}_{snapshot_date}_{run_slot}")

    crawled_at_raw = meta.get("crawled_at")
    crawled_at = (
        datetime.fromisoformat(str(crawled_at_raw))
        if crawled_at_raw
        else datetime.now(UTC)
    )
    if crawled_at.tzinfo is None:
        crawled_at = crawled_at.replace(tzinfo=UTC)

    raw_items = read_raw_jsonl_gz(raw_jsonl_path)
    dict_items = [item for item in raw_items if isinstance(item, dict)]
    drift_report = detect_schema_drift(dict_items)

    valid_records, rejected_records = validate_listings(
        raw_items,
        category_id=category_id,
        crawled_at=crawled_at,
        run_slot=run_slot,
        sort_mode=sort_mode,
    )
    deduped_records = deduplicate_valid_records(valid_records)

    parquet_path = (
        data_root
        / "processed"
        / f"category_id={category_id}"
        / f"snapshot_date={snapshot_date}"
        / f"run_slot={run_slot}"
        / "listings.parquet"
    )
    write_parquet(deduped_records, parquet_path)

    rejected_path: Path | None = None
    if rejected_records:
        rejected_path = (
            data_root
            / "rejected"
            / f"snapshot_date={snapshot_date}"
            / f"rejected_{run_id}.jsonl.gz"
        )
        write_rejected_jsonl_gz(rejected_records, rejected_path)

    drift_path = data_root / "ops" / "schema_drift" / f"drift_{run_id}.json"
    write_drift_report(
        drift_report,
        run_id=run_id,
        category_id=category_id,
        snapshot_date=snapshot_date,
        run_slot=run_slot,
        output_path=drift_path,
    )

    return ProcessPartitionResult(
        run_id=run_id,
        category_id=category_id,
        snapshot_date=snapshot_date,
        run_slot=run_slot,
        raw_dir=raw_dir,
        raw_jsonl_path=raw_jsonl_path,
        metadata_path=metadata_path,
        parquet_path=parquet_path,
        rejected_path=rejected_path,
        drift_path=drift_path,
        raw_count=len(raw_items),
        valid_count=len(valid_records),
        dedup_count=len(deduped_records),
        rejected_count=len(rejected_records),
        drift_count=drift_report.drift_count,
    )


def discover_raw_partitions(
    data_root: Path,
    *,
    category_id: str | None = None,
    snapshot_date: str | None = None,
    run_slot: str | None = None,
) -> list[Path]:
    """Discover raw partition directories under `<data_root>/raw` matching optional filters."""
    raw_root = data_root / "raw"
    if not raw_root.exists():
        return []

    cat_glob = f"category_id={category_id}" if category_id else "category_id=*"
    date_glob = f"snapshot_date={snapshot_date}" if snapshot_date else "snapshot_date=*"
    slot_glob = f"run_slot={run_slot}" if run_slot else "run_slot=*"

    pattern = f"{cat_glob}/{date_glob}/{slot_glob}/listings.jsonl.gz"
    partitions: list[Path] = []
    for jsonl_file in sorted(raw_root.glob(pattern)):
        partitions.append(jsonl_file.parent)
    return partitions
