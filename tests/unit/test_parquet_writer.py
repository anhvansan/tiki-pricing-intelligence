"""Unit tests for strict PyArrow Parquet writer, DLQ routing, and mock GCS uploader."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from src.crawler.validator import TikiListingV1
from src.loader.gcs_uploader import (
    GCSUploader,
    build_gcs_blob_path,
    process_and_upload_partition,
)
from src.loader.parquet_writer import (
    TIKI_LISTING_V1_ARROW_SCHEMA,
    deduplicate_valid_records,
    process_raw_partition,
    records_to_arrow_table,
)

FIXTURE_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "page_001.json"


def _make_listing(**overrides: object) -> TikiListingV1:
    base: dict[str, object] = {
        "product_id": 1001,
        "seller_product_id": None,
        "sku": None,
        "master_product_sku": None,
        "name": "Test Product",
        "brand_name": None,
        "category_id": "1789",
        "primary_category_path": None,
        "price": 100_000,
        "original_price": 120_000,
        "discount_rate": 17,
        "is_flash_deal": False,
        "quantity_sold_value": None,
        "rating_average": None,
        "review_count": 0,
        "availability": True,
        "position": None,
        "is_ad": False,
        "seller_id": None,
        "seller_type": None,
        "tiki_verified": False,
        "seller_group": "Marketplace",
        "origin": None,
        "sort_mode": "top_seller",
        "crawled_at": datetime(2026, 12, 1, 7, 0, tzinfo=UTC),
        "snapshot_date": date(2026, 12, 1),
        "run_slot": "1400",
        "request_id": None,
        "price_promo_hash": "abc123",
    }
    return TikiListingV1(**{**base, **overrides})


def test_arrow_schema_handles_all_null_columns_and_empty_records() -> None:
    """Verify strict Arrow schema is preserved even for empty tables or all-null columns."""
    empty_table = records_to_arrow_table([])
    assert empty_table.num_rows == 0
    assert empty_table.schema.equals(TIKI_LISTING_V1_ARROW_SCHEMA, check_metadata=False)

    all_null_record = _make_listing()
    null_table = records_to_arrow_table([all_null_record])
    assert null_table.num_rows == 1
    assert null_table.schema.equals(TIKI_LISTING_V1_ARROW_SCHEMA, check_metadata=False)


def test_deduplicate_valid_records_keeps_smallest_position() -> None:
    """Duplicate product_id should keep the record with the lowest listing position."""
    r1 = _make_listing(product_id=42, position=10, price=200_000)
    r2 = _make_listing(product_id=42, position=2, price=190_000)
    r3 = _make_listing(product_id=42, position=None, price=210_000)
    r4 = _make_listing(product_id=99, position=5)

    deduped = deduplicate_valid_records([r1, r2, r3, r4])
    assert len(deduped) == 2
    by_id = {r.product_id: r for r in deduped}
    assert by_id[42].position == 2
    assert by_id[42].price == 190_000
    assert by_id[99].position == 5


def _stage_sample_raw_partition(tmp_path: Path) -> Path:
    raw_dir = (
        tmp_path
        / "raw"
        / "category_id=1789"
        / "snapshot_date=2026-12-01"
        / "run_slot=1400"
    )
    raw_dir.mkdir(parents=True, exist_ok=True)

    fixture_items = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))["data"]
    dup_item = {**fixture_items[0]}  # same id at later position -> should deduplicate
    missing_id_item = {"name": "No ID", "price": 1000}
    negative_price_item = {"id": 999999999, "name": "Bad Price", "price": -100}

    jsonl_path = raw_dir / "listings.jsonl.gz"
    with gzip.open(jsonl_path, "wt", encoding="utf-8") as gz_fh:
        for item in [*fixture_items, dup_item, missing_id_item, negative_price_item]:
            gz_fh.write(json.dumps(item, ensure_ascii=False) + "\n")
        gz_fh.write("{corrupt-json-line\n")

    meta = {
        "run_id": "1789_2026-12-01_1400_test01",
        "category_id": "1789",
        "snapshot_date": "2026-12-01",
        "run_slot": "1400",
        "sort_mode": "top_seller",
        "crawled_at": "2026-12-01T07:00:00+00:00",
    }
    (raw_dir / "_metadata.json").write_text(json.dumps(meta), encoding="utf-8")
    return raw_dir


def test_process_raw_partition_end_to_end(tmp_path: Path) -> None:
    """Validate raw JSONL.gz -> Snappy Parquet + rejected DLQ + drift report."""
    raw_dir = _stage_sample_raw_partition(tmp_path)
    result = process_raw_partition(raw_dir=raw_dir, data_root=tmp_path)

    assert result.raw_count == 44
    assert result.valid_count == 41
    assert result.dedup_count == 40
    assert result.rejected_count == 3
    assert result.parquet_path.exists()
    assert result.rejected_path is not None and result.rejected_path.exists()
    assert result.drift_path.exists()

    table = pq.read_table(result.parquet_path)
    assert table.num_rows == 40
    assert table.schema.equals(TIKI_LISTING_V1_ARROW_SCHEMA, check_metadata=False)
    product_ids = table.column("product_id").to_pylist()
    assert len(product_ids) == len(set(product_ids))

    with gzip.open(result.rejected_path, "rt", encoding="utf-8") as gz_fh:
        rejected_rows = [json.loads(line) for line in gz_fh]
    assert [r["error_type"] for r in rejected_rows] == [
        "missing_id",
        "negative_price",
        "corrupt_json",
    ]


def test_gcs_blob_path_and_mock_uploader(tmp_path: Path) -> None:
    """Verify POSIX GCS blob paths and idempotent upload calls using a mock GCS client."""
    raw_dir = _stage_sample_raw_partition(tmp_path)

    mock_client = MagicMock()
    mock_bucket = MagicMock()
    mock_client.bucket.return_value = mock_bucket
    mock_blob = MagicMock()
    mock_bucket.blob.return_value = mock_blob

    uploader = GCSUploader("tiki-test-bucket", storage_client=mock_client)
    res, uris = process_and_upload_partition(
        raw_dir=raw_dir,
        data_root=tmp_path,
        uploader=uploader,
    )

    assert len(uris) == 5
    expected_blobs = [
        build_gcs_blob_path(res.raw_jsonl_path, tmp_path),
        build_gcs_blob_path(res.metadata_path, tmp_path),
        build_gcs_blob_path(res.parquet_path, tmp_path),
        build_gcs_blob_path(res.rejected_path, tmp_path),  # type: ignore[arg-type]
        build_gcs_blob_path(res.drift_path, tmp_path),
    ]
    assert all("\\" not in b for b in expected_blobs)
    assert expected_blobs[0] == (
        "raw/category_id=1789/snapshot_date=2026-12-01/run_slot=1400/listings.jsonl.gz"
    )
    assert expected_blobs[2] == (
        "processed/category_id=1789/snapshot_date=2026-12-01/run_slot=1400/listings.parquet"
    )
    assert mock_bucket.blob.call_count == 5
    assert mock_blob.upload_from_filename.call_count == 5
