"""Reusable Airflow task callables for crawl, GCS upload, and BigQuery load."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.common.config import get_settings
from src.crawler.parser import VN_TIMEZONE, build_raw_output_dir, resolve_data_root
from src.crawler.run import run_crawl
from src.loader.bq_loader import BigQueryLoader
from src.loader.gcs_uploader import (
    GCSUploader,
    process_and_upload_partition,
    resolve_credentials_path,
)

HOT_RUN_SLOTS: tuple[str, ...] = ("0830", "1230", "1830", "2230")


def resolve_hot_run_slot(now_utc: datetime | None = None) -> str:
    """Map current Vietnam local time (`Asia/Ho_Chi_Minh`) to the nearest Hot run slot."""
    current = now_utc or datetime.now(UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    vn_now = current.astimezone(VN_TIMEZONE)
    minutes = vn_now.hour * 60 + vn_now.minute

    if minutes < 10 * 60 + 30:
        return "0830"
    if minutes < 15 * 60 + 30:
        return "1230"
    if minutes < 20 * 60 + 30:
        return "1830"
    return "2230"


def task_crawl_category(
    category_id: str,
    run_slot: str | None = None,
    data_root: Path | None = None,
) -> dict[str, Any]:
    """Crawl one Tiki category, persist `.jsonl.gz`, and return XCom-safe partition metadata."""
    slot = run_slot or resolve_hot_run_slot()
    root = data_root or resolve_data_root(get_settings().data_root)

    results = asyncio.run(
        run_crawl(
            category_selector=category_id,
            run_slot=slot,
            data_root=root,
        )
    )
    if not results:
        raise RuntimeError(f"Crawl returned no results for category={category_id}, slot={slot}")

    res = results[0]
    meta = res.metadata
    if meta["pages_succeeded"] == 0 or meta["circuit_breaker_tripped"]:
        raise RuntimeError(
            f"Crawl failed for category={category_id}, slot={slot}: "
            f"pages_succeeded={meta['pages_succeeded']}, "
            f"circuit_breaker_tripped={meta['circuit_breaker_tripped']}"
        )

    raw_dir = build_raw_output_dir(
        data_root=root,
        category_id=category_id,
        snapshot_date=res.snapshot_date,
        run_slot=slot,
    )
    return {
        "category_id": str(meta["category_id"]),
        "snapshot_date": str(res.snapshot_date),
        "run_slot": str(slot),
        "raw_dir": str(raw_dir),
        "items_collected": int(meta["items_collected"]),
        "coverage_rate": float(meta["coverage_rate"]),
    }


def task_validate_and_upload_gcs(
    crawl_info: dict[str, Any],
    data_root: Path | None = None,
    uploader: GCSUploader | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Validate raw JSONL.gz -> Parquet/DLQ/Drift and upload partition artifacts to GCS."""
    settings = get_settings()
    root = data_root or resolve_data_root(settings.data_root)

    active_uploader = uploader
    if active_uploader is None and not dry_run:
        cred_path = resolve_credentials_path(settings.google_application_credentials)
        active_uploader = GCSUploader(
            bucket_name=settings.gcs_bucket_name,
            credentials_path=cred_path if cred_path.exists() else None,
        )

    raw_dir = Path(crawl_info["raw_dir"])
    result, uploaded_uris = process_and_upload_partition(
        raw_dir=raw_dir,
        data_root=root,
        uploader=active_uploader,
        dry_run=dry_run,
    )
    return {
        "category_id": result.category_id,
        "snapshot_date": result.snapshot_date,
        "run_slot": result.run_slot,
        "raw_dir": str(raw_dir),
        "dedup_count": result.dedup_count,
        "rejected_count": result.rejected_count,
        "drift_count": result.drift_count,
        "uploaded_count": len(uploaded_uris),
    }


def task_load_bigquery(
    upload_info: dict[str, Any],
    dataset_id: str = "tiki_raw",
    data_root: Path | None = None,
    loader: BigQueryLoader | None = None,
) -> dict[str, Any]:
    """Batch-load processed Parquet and ops metadata from GCS into BigQuery `tiki_raw`."""
    settings = get_settings()
    root = data_root or resolve_data_root(settings.data_root)

    active_loader = loader
    if active_loader is None:
        cred_path = resolve_credentials_path(settings.google_application_credentials)
        active_loader = BigQueryLoader(
            project_id=settings.gcp_project_id,
            dataset_id=dataset_id,
            location=settings.bq_location,
            credentials_path=cred_path if cred_path.exists() else None,
        )

    active_loader.ensure_tables()
    res = active_loader.load_partition(
        raw_dir=Path(upload_info["raw_dir"]),
        data_root=root,
        bucket_name=settings.gcs_bucket_name,
    )
    return {
        "category_id": res.category_id,
        "snapshot_date": res.snapshot_date,
        "run_slot": res.run_slot,
        "listings_rows_loaded": res.listings_rows_loaded,
        "crawl_run_rows_loaded": res.crawl_run_rows_loaded,
        "rejected_rows_loaded": res.rejected_rows_loaded,
        "drift_rows_loaded": res.drift_rows_loaded,
        "gcs_parquet_uri": res.gcs_parquet_uri,
    }
