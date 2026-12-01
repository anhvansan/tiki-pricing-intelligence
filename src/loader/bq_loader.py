"""Idempotent BigQuery Batch Loader from GCS Parquet & Ops JSON artifacts."""

from __future__ import annotations

import argparse
import gzip
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from src.common.config import get_settings
from src.crawler.parser import resolve_data_root
from src.loader.gcs_uploader import resolve_credentials_path
from src.loader.parquet_writer import discover_raw_partitions

RAW_LISTINGS_BQ_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("product_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("seller_product_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("sku", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("master_product_sku", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("brand_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("category_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("primary_category_path", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("price", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("original_price", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("discount_rate", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("is_flash_deal", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("quantity_sold_value", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_average", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("review_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("availability", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("position", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_ad", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("seller_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("seller_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("tiki_verified", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("seller_group", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("origin", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("sort_mode", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("crawled_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("run_slot", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("request_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("price_promo_hash", "STRING", mode="REQUIRED"),
]

OPS_CRAWL_RUN_BQ_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("category_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("category_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_key", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("sort_mode", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("run_slot", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("crawled_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("pages_requested", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("pages_succeeded", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("pages_failed", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_latency_ms", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("paging_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("expected_items", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("items_collected", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("unique_product_ids", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("coverage_rate", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("circuit_breaker_tripped", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("rejected_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("drift_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP", mode="REQUIRED"),
]

OPS_REJECTED_RECORDS_BQ_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("category_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("run_slot", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("crawled_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("error_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("error_detail", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("raw_payload_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP", mode="REQUIRED"),
]

OPS_SCHEMA_DRIFT_BQ_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("category_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("run_slot", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("drift_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("has_drift", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("added_fields_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("removed_fields_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("type_changed_fields_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP", mode="REQUIRED"),
]


@dataclass(frozen=True)
class BQLoadResult:
    """Summary of an idempotent BigQuery load for one partition."""

    run_id: str
    category_id: str
    snapshot_date: str
    run_slot: str
    gcs_parquet_uri: str
    listings_rows_loaded: int
    crawl_run_rows_loaded: int
    rejected_rows_loaded: int
    drift_rows_loaded: int


def build_processed_gcs_uri(
    bucket_name: str,
    category_id: str,
    snapshot_date: str,
    run_slot: str,
) -> str:
    """Return canonical GCS URI for a partition's processed Parquet file."""
    return (
        f"gs://{bucket_name}/processed/"
        f"category_id={category_id}/"
        f"snapshot_date={snapshot_date}/"
        f"run_slot={run_slot}/listings.parquet"
    )


def build_stage_swap_sql(target_table: str, staging_table: str) -> str:
    """Build parameterized transactional Stage-and-Swap SQL for idempotent loads (R9)."""
    return (
        "BEGIN TRANSACTION;\n"
        f"DELETE FROM `{target_table}`\n"
        "WHERE snapshot_date = @snapshot_date\n"
        "  AND category_id = @category_id\n"
        "  AND run_slot = @run_slot;\n"
        f"INSERT INTO `{target_table}`\n"
        f"SELECT * FROM `{staging_table}`;\n"
        "COMMIT TRANSACTION;"
    )


def build_crawl_run_row(
    meta: dict[str, Any],
    *,
    rejected_count: int,
    drift_count: int,
    loaded_at: datetime | None = None,
) -> dict[str, Any]:
    """Normalize `_metadata.json` into a BigQuery `ops_crawl_run` row."""
    ts = (loaded_at or datetime.now(UTC)).isoformat()
    return {
        "run_id": str(meta["run_id"]),
        "category_id": str(meta["category_id"]),
        "category_name": meta.get("category_name"),
        "url_key": meta.get("url_key"),
        "sort_mode": meta.get("sort_mode"),
        "run_slot": str(meta["run_slot"]),
        "crawled_at": str(meta["crawled_at"]),
        "snapshot_date": str(meta["snapshot_date"]),
        "pages_requested": meta.get("pages_requested"),
        "pages_succeeded": meta.get("pages_succeeded"),
        "pages_failed": meta.get("pages_failed"),
        "avg_latency_ms": meta.get("avg_latency_ms"),
        "paging_total": meta.get("paging_total"),
        "expected_items": meta.get("expected_items"),
        "items_collected": meta.get("items_collected"),
        "unique_product_ids": meta.get("unique_product_ids"),
        "coverage_rate": meta.get("coverage_rate"),
        "circuit_breaker_tripped": meta.get("circuit_breaker_tripped"),
        "rejected_count": rejected_count,
        "drift_count": drift_count,
        "loaded_at": ts,
    }


def build_drift_row(
    drift_payload: dict[str, Any],
    *,
    loaded_at: datetime | None = None,
) -> dict[str, Any]:
    """Normalize `drift_<run_id>.json` into a BigQuery `ops_schema_drift` row."""
    ts = (loaded_at or datetime.now(UTC)).isoformat()
    return {
        "run_id": str(drift_payload["run_id"]),
        "category_id": str(drift_payload["category_id"]),
        "snapshot_date": str(drift_payload["snapshot_date"]),
        "run_slot": str(drift_payload["run_slot"]),
        "drift_count": int(drift_payload.get("drift_count", 0)),
        "has_drift": bool(drift_payload.get("has_drift", False)),
        "added_fields_json": json.dumps(
            drift_payload.get("added_fields", []), ensure_ascii=False
        ),
        "removed_fields_json": json.dumps(
            drift_payload.get("removed_fields", []), ensure_ascii=False
        ),
        "type_changed_fields_json": json.dumps(
            drift_payload.get("type_changed_fields", {}), ensure_ascii=False
        ),
        "loaded_at": ts,
    }


def build_rejected_rows(
    rejected_path: Path,
    *,
    run_id: str,
    snapshot_date: str,
    loaded_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Read `rejected_<run_id>.jsonl.gz` into BigQuery `ops_rejected_records` rows."""
    if not rejected_path.exists():
        return []
    ts = (loaded_at or datetime.now(UTC)).isoformat()
    rows: list[dict[str, Any]] = []
    with gzip.open(rejected_path, mode="rt", encoding="utf-8") as gz_fh:
        for line in gz_fh:
            stripped = line.strip()
            if not stripped:
                continue
            item = json.loads(stripped)
            rows.append(
                {
                    "run_id": run_id,
                    "category_id": str(item["category_id"]),
                    "snapshot_date": snapshot_date,
                    "run_slot": str(item["run_slot"]),
                    "crawled_at": str(item["crawled_at"]),
                    "error_type": str(item["error_type"]),
                    "error_detail": item.get("error_detail"),
                    "raw_payload_json": json.dumps(
                        item.get("raw_payload"), ensure_ascii=False
                    ),
                    "loaded_at": ts,
                }
            )
    return rows


class BigQueryLoader:
    """Idempotent BigQuery batch loader using Stage-and-Delete/Insert transactions."""

    def __init__(
        self,
        project_id: str,
        dataset_id: str = "tiki_raw",
        *,
        location: str = "asia-southeast1",
        credentials_path: Path | None = None,
        bq_client: Any | None = None,
    ) -> None:
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.location = location
        if bq_client is not None:
            self._client = bq_client
        elif credentials_path is not None:
            self._client = bigquery.Client.from_service_account_json(
                str(credentials_path),
                project=project_id,
                location=location,
            )
        else:
            self._client = bigquery.Client(project=project_id, location=location)

    def _table_id(self, table_name: str) -> str:
        return f"{self.project_id}.{self.dataset_id}.{table_name}"

    def ensure_tables(self) -> None:
        """Create partitioned & clustered target tables in `tiki_raw` if absent."""
        specs: list[tuple[str, list[bigquery.SchemaField], list[str]]] = [
            ("raw_listings", RAW_LISTINGS_BQ_SCHEMA, ["category_id", "brand_name"]),
            ("ops_crawl_run", OPS_CRAWL_RUN_BQ_SCHEMA, ["category_id"]),
            ("ops_rejected_records", OPS_REJECTED_RECORDS_BQ_SCHEMA, ["category_id", "error_type"]),
            ("ops_schema_drift", OPS_SCHEMA_DRIFT_BQ_SCHEMA, ["category_id"]),
        ]
        for table_name, schema, clustering_fields in specs:
            table = bigquery.Table(self._table_id(table_name), schema=schema)
            table.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="snapshot_date",
            )
            table.clustering_fields = clustering_fields
            self._client.create_table(table, exists_ok=True)

    def _swap_params(
        self,
        *,
        snapshot_date: str,
        category_id: str,
        run_slot: str,
    ) -> list[bigquery.ScalarQueryParameter]:
        return [
            bigquery.ScalarQueryParameter("snapshot_date", "DATE", snapshot_date),
            bigquery.ScalarQueryParameter("category_id", "STRING", category_id),
            bigquery.ScalarQueryParameter("run_slot", "STRING", run_slot),
        ]

    def _delete_slot(
        self,
        target_table: str,
        *,
        snapshot_date: str,
        category_id: str,
        run_slot: str,
    ) -> None:
        sql = (
            f"DELETE FROM `{target_table}`\n"
            "WHERE snapshot_date = @snapshot_date\n"
            "  AND category_id = @category_id\n"
            "  AND run_slot = @run_slot;"
        )
        cfg = bigquery.QueryJobConfig(
            query_parameters=self._swap_params(
                snapshot_date=snapshot_date,
                category_id=category_id,
                run_slot=run_slot,
            )
        )
        self._client.query(sql, job_config=cfg, location=self.location).result()

    def load_listings_partition(
        self,
        *,
        category_id: str,
        snapshot_date: str,
        run_slot: str,
        gcs_uri: str,
    ) -> int:
        """Batch-load GCS Parquet into staging, then transactionally swap into `raw_listings`."""
        target_table = self._table_id("raw_listings")
        staging_table = self._table_id(f"_stg_listings_{uuid.uuid4().hex[:8]}")

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        try:
            load_job = self._client.load_table_from_uri(
                gcs_uri,
                staging_table,
                job_config=job_config,
                location=self.location,
            )
            load_job.result()

            swap_sql = build_stage_swap_sql(target_table, staging_table)
            query_cfg = bigquery.QueryJobConfig(
                query_parameters=self._swap_params(
                    snapshot_date=snapshot_date,
                    category_id=category_id,
                    run_slot=run_slot,
                )
            )
            self._client.query(swap_sql, job_config=query_cfg, location=self.location).result()
            return int(load_job.output_rows or 0)
        finally:
            self._client.delete_table(staging_table, not_found_ok=True)

    def load_ops_records(
        self,
        *,
        table_name: str,
        rows: list[dict[str, Any]],
        schema: list[bigquery.SchemaField],
        category_id: str,
        snapshot_date: str,
        run_slot: str,
    ) -> int:
        """Batch-load JSON ops rows via staging table + transactional Stage-and-Swap."""
        target_table = self._table_id(table_name)
        if not rows:
            self._delete_slot(
                target_table,
                snapshot_date=snapshot_date,
                category_id=category_id,
                run_slot=run_slot,
            )
            return 0

        staging_table = self._table_id(f"_stg_{table_name}_{uuid.uuid4().hex[:8]}")
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        try:
            load_job = self._client.load_table_from_json(
                rows,
                staging_table,
                job_config=job_config,
                location=self.location,
            )
            load_job.result()

            swap_sql = build_stage_swap_sql(target_table, staging_table)
            query_cfg = bigquery.QueryJobConfig(
                query_parameters=self._swap_params(
                    snapshot_date=snapshot_date,
                    category_id=category_id,
                    run_slot=run_slot,
                )
            )
            self._client.query(swap_sql, job_config=query_cfg, location=self.location).result()
            return int(load_job.output_rows or len(rows))
        finally:
            self._client.delete_table(staging_table, not_found_ok=True)

    def load_partition(
        self,
        *,
        raw_dir: Path,
        data_root: Path,
        bucket_name: str,
    ) -> BQLoadResult:
        """Load `raw_listings`, `ops_crawl_run`, `ops_schema_drift`, and `ops_rejected_records`."""
        meta_path = raw_dir / "_metadata.json"
        if not meta_path.exists():
            raise FileNotFoundError(f"Metadata file not found: {meta_path}")
        meta = json.loads(meta_path.read_text(encoding="utf-8"))

        category_id = str(meta["category_id"])
        snapshot_date = str(meta["snapshot_date"])
        run_slot = str(meta["run_slot"])
        run_id = str(meta.get("run_id") or f"{category_id}_{snapshot_date}_{run_slot}")

        drift_path = data_root / "ops" / "schema_drift" / f"drift_{run_id}.json"
        drift_payload = (
            json.loads(drift_path.read_text(encoding="utf-8"))
            if drift_path.exists()
            else {
                "run_id": run_id,
                "category_id": category_id,
                "snapshot_date": snapshot_date,
                "run_slot": run_slot,
                "drift_count": 0,
                "has_drift": False,
            }
        )

        rejected_path = (
            data_root
            / "rejected"
            / f"snapshot_date={snapshot_date}"
            / f"rejected_{run_id}.jsonl.gz"
        )
        rejected_rows = build_rejected_rows(
            rejected_path,
            run_id=run_id,
            snapshot_date=snapshot_date,
        )

        gcs_uri = build_processed_gcs_uri(
            bucket_name=bucket_name,
            category_id=category_id,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
        )

        listings_loaded = self.load_listings_partition(
            category_id=category_id,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
            gcs_uri=gcs_uri,
        )

        crawl_run_row = build_crawl_run_row(
            meta,
            rejected_count=len(rejected_rows),
            drift_count=int(drift_payload.get("drift_count", 0)),
        )
        crawl_run_loaded = self.load_ops_records(
            table_name="ops_crawl_run",
            rows=[crawl_run_row],
            schema=OPS_CRAWL_RUN_BQ_SCHEMA,
            category_id=category_id,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
        )
        rejected_loaded = self.load_ops_records(
            table_name="ops_rejected_records",
            rows=rejected_rows,
            schema=OPS_REJECTED_RECORDS_BQ_SCHEMA,
            category_id=category_id,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
        )
        drift_loaded = self.load_ops_records(
            table_name="ops_schema_drift",
            rows=[build_drift_row(drift_payload)],
            schema=OPS_SCHEMA_DRIFT_BQ_SCHEMA,
            category_id=category_id,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
        )

        return BQLoadResult(
            run_id=run_id,
            category_id=category_id,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
            gcs_parquet_uri=gcs_uri,
            listings_rows_loaded=listings_loaded,
            crawl_run_rows_loaded=crawl_run_loaded,
            rejected_rows_loaded=rejected_loaded,
            drift_rows_loaded=drift_loaded,
        )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for `python -m src.loader.bq_loader`."""
    parser = argparse.ArgumentParser(
        description="Idempotently batch-load GCS processed Parquet + ops logs into BigQuery",
    )
    parser.add_argument("--category", default=None, help="Filter by category_id (e.g. 1789)")
    parser.add_argument("--date", default=None, help="Filter by snapshot_date (YYYY-MM-DD)")
    parser.add_argument("--slot", default=None, help="Filter by run_slot (e.g. 1400, daily)")
    parser.add_argument(
        "--all",
        action="store_true",
        help="Load all discovered partitions matching any filters",
    )
    parser.add_argument(
        "--dataset",
        default="tiki_raw",
        help="Target BigQuery raw dataset name (default: tiki_raw)",
    )
    parser.add_argument(
        "--data-root",
        type=Path,
        default=None,
        help="Optional override for DATA_ROOT directory",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(argv)
    if not args.all and not any([args.category, args.date, args.slot]):
        raise SystemExit("Specify at least one filter (--category/--date/--slot) or --all.")

    settings = get_settings()
    data_root = args.data_root or resolve_data_root(settings.data_root)
    partitions = discover_raw_partitions(
        data_root,
        category_id=args.category,
        snapshot_date=args.date,
        run_slot=args.slot,
    )
    if not partitions:
        print(f"No partitions found under {data_root / 'raw'} matching filters.")
        return 1

    cred_path = resolve_credentials_path(settings.google_application_credentials)
    loader = BigQueryLoader(
        project_id=settings.gcp_project_id,
        dataset_id=args.dataset,
        location=settings.bq_location,
        credentials_path=cred_path if cred_path.exists() else None,
    )
    loader.ensure_tables()

    for raw_dir in partitions:
        res = loader.load_partition(
            raw_dir=raw_dir,
            data_root=data_root,
            bucket_name=settings.gcs_bucket_name,
        )
        print(
            f"[bq] cat={res.category_id} date={res.snapshot_date} slot={res.run_slot} "
            f"listings={res.listings_rows_loaded} crawl_run={res.crawl_run_rows_loaded} "
            f"rejected={res.rejected_rows_loaded} drift={res.drift_rows_loaded} "
            f"<- {res.gcs_parquet_uri}"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
