"""Offline unit tests for the BigQuery idempotent Stage-and-Swap loader."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

from google.cloud import bigquery

from src.loader.bq_loader import (
    BigQueryLoader,
    build_crawl_run_row,
    build_drift_row,
    build_processed_gcs_uri,
    build_rejected_rows,
    build_stage_swap_sql,
)


def test_build_processed_gcs_uri() -> None:
    """Verify canonical processed Parquet GCS URI structure."""
    uri = build_processed_gcs_uri(
        bucket_name="tiki-price-intel-raw-van",
        category_id="1789",
        snapshot_date="2026-12-01",
        run_slot="1400",
    )
    assert uri == (
        "gs://tiki-price-intel-raw-van/processed/"
        "category_id=1789/snapshot_date=2026-12-01/run_slot=1400/listings.parquet"
    )


def test_build_stage_swap_sql_is_transactional_and_parameterized() -> None:
    """Verify Stage-and-Swap SQL uses BEGIN/COMMIT TRANSACTION and query parameters."""
    sql = build_stage_swap_sql(
        "proj.tiki_raw.raw_listings",
        "proj.tiki_raw._stg_listings_1234",
    )
    assert "BEGIN TRANSACTION;" in sql
    assert "DELETE FROM `proj.tiki_raw.raw_listings`" in sql
    assert "@snapshot_date" in sql
    assert "@category_id" in sql
    assert "@run_slot" in sql
    assert "INSERT INTO `proj.tiki_raw.raw_listings`" in sql
    assert "SELECT * FROM `proj.tiki_raw._stg_listings_1234`;" in sql
    assert "COMMIT TRANSACTION;" in sql


def test_build_crawl_run_drift_and_rejected_rows(tmp_path: Path) -> None:
    """Verify row builders for ops_crawl_run, ops_schema_drift, and ops_rejected_records."""
    ts = datetime(2026, 12, 1, 7, 30, tzinfo=UTC)
    meta = {
        "run_id": "1789_2026-12-01_1400_abc",
        "category_id": "1789",
        "category_name": "Điện Thoại",
        "url_key": "dien-thoai",
        "sort_mode": "top_seller",
        "run_slot": "1400",
        "crawled_at": "2026-12-01T07:25:19+00:00",
        "snapshot_date": "2026-12-01",
        "pages_requested": 3,
        "pages_succeeded": 3,
        "pages_failed": 0,
        "avg_latency_ms": 131.99,
        "paging_total": 112,
        "expected_items": 112,
        "items_collected": 112,
        "unique_product_ids": 112,
        "coverage_rate": 1.0,
        "circuit_breaker_tripped": False,
    }
    crawl_row = build_crawl_run_row(meta, rejected_count=2, drift_count=1, loaded_at=ts)
    assert crawl_row["rejected_count"] == 2
    assert crawl_row["drift_count"] == 1
    assert crawl_row["loaded_at"] == ts.isoformat()

    drift_row = build_drift_row(
        {
            "run_id": "1789_2026-12-01_1400_abc",
            "category_id": "1789",
            "snapshot_date": "2026-12-01",
            "run_slot": "1400",
            "drift_count": 1,
            "has_drift": True,
            "added_fields": ["new_col"],
            "removed_fields": [],
            "type_changed_fields": {},
        },
        loaded_at=ts,
    )
    assert drift_row["has_drift"] is True
    assert drift_row["added_fields_json"] == '["new_col"]'

    rejected_gz = tmp_path / "rejected_abc.jsonl.gz"
    with gzip.open(rejected_gz, "wt", encoding="utf-8") as gz_fh:
        gz_fh.write(
            json.dumps(
                {
                    "error_type": "negative_price",
                    "error_detail": "price < 0",
                    "raw_payload": {"id": 1, "price": -10},
                    "category_id": "1789",
                    "run_slot": "1400",
                    "crawled_at": "2026-12-01T07:25:19+00:00",
                }
            )
            + "\n"
        )
    rej_rows = build_rejected_rows(
        rejected_gz,
        run_id="1789_2026-12-01_1400_abc",
        snapshot_date="2026-12-01",
        loaded_at=ts,
    )
    assert len(rej_rows) == 1
    assert rej_rows[0]["error_type"] == "negative_price"


def test_load_listings_partition_uses_batch_parquet_load_and_cleans_staging() -> None:
    """Verify Batch Parquet load job, Stage-and-Swap query, and staging cleanup."""
    mock_client = MagicMock()
    mock_load_job = MagicMock()
    mock_load_job.output_rows = 112
    mock_client.load_table_from_uri.return_value = mock_load_job
    mock_query_job = MagicMock()
    mock_client.query.return_value = mock_query_job

    loader = BigQueryLoader(
        project_id="proj",
        dataset_id="tiki_raw",
        location="asia-southeast1",
        bq_client=mock_client,
    )
    rows = loader.load_listings_partition(
        category_id="1789",
        snapshot_date="2026-12-01",
        run_slot="1400",
        gcs_uri="gs://bucket/processed/category_id=1789/snapshot_date=2026-12-01/run_slot=1400/listings.parquet",
    )

    assert rows == 112
    mock_client.load_table_from_uri.assert_called_once()
    load_kwargs = mock_client.load_table_from_uri.call_args.kwargs
    assert load_kwargs["job_config"].source_format == bigquery.SourceFormat.PARQUET
    assert load_kwargs["job_config"].write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    mock_client.query.assert_called_once()
    mock_client.delete_table.assert_called_once()
