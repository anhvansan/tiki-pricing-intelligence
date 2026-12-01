"""Verify `tiki_raw.raw_listings` layout and benchmark Partitioning + Clustering cost."""

from __future__ import annotations

import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from google.api_core.exceptions import GoogleAPIError  # noqa: E402
from google.cloud import bigquery  # noqa: E402

from src.common.config import get_settings  # noqa: E402
from src.loader.gcs_uploader import resolve_credentials_path  # noqa: E402


@dataclass(frozen=True)
class QueryCostMetric:
    """Measured BigQuery bytes processed and billed for one benchmark query."""

    experiment: str
    variant: str
    job_id: str
    total_bytes_processed: int
    total_bytes_billed: int
    row_count: int
    source: str


def compute_reduction_pct(unoptimized_bytes: int, optimized_bytes: int) -> float:
    """Compute percentage byte reduction from unoptimized to optimized table."""
    if unoptimized_bytes <= 0:
        return 0.0
    return round(((unoptimized_bytes - optimized_bytes) / unoptimized_bytes) * 100.0, 2)


def _fetch_job_bytes(
    client: bigquery.Client,
    *,
    location: str,
    job: bigquery.QueryJob,
) -> tuple[int, int, str]:
    """Read bytes processed/billed from `INFORMATION_SCHEMA.JOBS_BY_USER` (or QueryJob fallback)."""
    sql = f"""
    SELECT total_bytes_processed, total_bytes_billed
    FROM `region-{location}`.INFORMATION_SCHEMA.JOBS_BY_USER
    WHERE job_id = @job_id
      AND creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
    LIMIT 1
    """
    cfg = bigquery.QueryJobConfig(
        use_query_cache=False,
        query_parameters=[bigquery.ScalarQueryParameter("job_id", "STRING", job.job_id)],
    )
    try:
        rows = list(client.query(sql, job_config=cfg, location=location).result())
        if rows:
            processed = int(rows[0]["total_bytes_processed"] or 0)
            billed = int(rows[0]["total_bytes_billed"] or 0)
            return processed, billed, "INFORMATION_SCHEMA.JOBS_BY_USER"
    except GoogleAPIError:
        pass
    return (
        int(job.total_bytes_processed or 0),
        int(job.total_bytes_billed or 0),
        "QueryJob",
    )


def _run_probe_query(
    client: bigquery.Client,
    *,
    location: str,
    experiment: str,
    variant: str,
    table_ref: str,
) -> QueryCostMetric:
    sql = f"""
    SELECT
        product_id,
        name,
        price,
        original_price,
        discount_rate
    FROM `{table_ref}`
    WHERE snapshot_date = DATE '2026-12-01'
      AND category_id = '1789'
      AND brand_name = 'Samsung'
    """
    cfg = bigquery.QueryJobConfig(use_query_cache=False)
    job = client.query(sql, job_config=cfg, location=location)
    rows = list(job.result())
    processed, billed, source = _fetch_job_bytes(client, location=location, job=job)
    return QueryCostMetric(
        experiment=experiment,
        variant=variant,
        job_id=job.job_id,
        total_bytes_processed=processed,
        total_bytes_billed=billed,
        row_count=len(rows),
        source=source,
    )


def verify_raw_listings_layout(
    client: bigquery.Client,
    *,
    project_id: str,
) -> dict[str, Any]:
    """Inspect `tiki_raw.raw_listings` partitioning and clustering metadata."""
    table = client.get_table(f"{project_id}.tiki_raw.raw_listings")
    partition_field = table.time_partitioning.field if table.time_partitioning else None
    partition_type = table.time_partitioning.type_ if table.time_partitioning else None
    clustering = list(table.clustering_fields or [])
    return {
        "full_table_id": table.full_table_id,
        "num_rows": int(table.num_rows or 0),
        "num_bytes": int(table.num_bytes or 0),
        "partition_type": partition_type,
        "partition_field": partition_field,
        "clustering_fields": clustering,
    }


def run_benchmark() -> int:
    """Create temporary benchmark tables in `tiki_dev`, measure bytes scanned, and clean up."""
    settings = get_settings()
    cred_path = resolve_credentials_path(settings.google_application_credentials)
    client = bigquery.Client.from_service_account_json(
        str(cred_path),
        project=settings.gcp_project_id,
        location=settings.bq_location,
    )

    layout = verify_raw_listings_layout(client, project_id=settings.gcp_project_id)
    print("=== 1. tiki_raw.raw_listings Metadata ===")
    print(
        f"table={layout['full_table_id']} rows={layout['num_rows']} bytes={layout['num_bytes']} "
        f"partition={layout['partition_type']}({layout['partition_field']}) "
        f"cluster={layout['clustering_fields']}"
    )

    run_suffix = uuid.uuid4().hex[:8]
    raw_table = f"{settings.gcp_project_id}.tiki_raw.raw_listings"
    t1_unopt = f"{settings.gcp_project_id}.tiki_dev._bench_1d_unopt_{run_suffix}"
    t1_opt = f"{settings.gcp_project_id}.tiki_dev._bench_1d_opt_{run_suffix}"
    t30_unopt = f"{settings.gcp_project_id}.tiki_dev._bench_30d_unopt_{run_suffix}"
    t30_opt = f"{settings.gcp_project_id}.tiki_dev._bench_30d_opt_{run_suffix}"

    temp_tables = [t1_unopt, t1_opt, t30_unopt, t30_opt]
    metrics: list[QueryCostMetric] = []

    try:
        # Experiment A: Real 1-day snapshot (4,108 rows)
        client.query(
            f"CREATE OR REPLACE TABLE `{t1_unopt}` AS SELECT * FROM `{raw_table}`;",
            location=settings.bq_location,
        ).result()
        client.query(
            f"""
            CREATE OR REPLACE TABLE `{t1_opt}`
            PARTITION BY snapshot_date
            CLUSTER BY category_id, brand_name AS
            SELECT * FROM `{raw_table}`;
            """,
            location=settings.bq_location,
        ).result()

        m1_unopt = _run_probe_query(
            client,
            location=settings.bq_location,
            experiment="A_1d_live_4108_rows",
            variant="unoptimized",
            table_ref=t1_unopt,
        )
        m1_opt = _run_probe_query(
            client,
            location=settings.bq_location,
            experiment="A_1d_live_4108_rows",
            variant="partition_cluster",
            table_ref=t1_opt,
        )
        metrics.extend([m1_unopt, m1_opt])

        # Experiment B: 30-day multi-partition benchmark derived from real rows (30 x 4,108)
        expand_sql = f"""
        SELECT
            r.* REPLACE (d AS snapshot_date)
        FROM `{raw_table}` AS r
        CROSS JOIN UNNEST(
            GENERATE_DATE_ARRAY(DATE '2026-11-02', DATE '2026-12-01')
        ) AS d
        """
        client.query(
            f"CREATE OR REPLACE TABLE `{t30_unopt}` AS {expand_sql};",
            location=settings.bq_location,
        ).result()
        client.query(
            f"""
            CREATE OR REPLACE TABLE `{t30_opt}`
            PARTITION BY snapshot_date
            CLUSTER BY category_id, brand_name AS
            {expand_sql};
            """,
            location=settings.bq_location,
        ).result()

        m30_unopt = _run_probe_query(
            client,
            location=settings.bq_location,
            experiment="B_30d_multi_partition",
            variant="unoptimized",
            table_ref=t30_unopt,
        )
        m30_opt = _run_probe_query(
            client,
            location=settings.bq_location,
            experiment="B_30d_multi_partition",
            variant="partition_cluster",
            table_ref=t30_opt,
        )
        metrics.extend([m30_unopt, m30_opt])
    finally:
        for tbl in temp_tables:
            client.delete_table(tbl, not_found_ok=True)

    print("\n=== 2. BigQuery Scan Benchmark (use_query_cache=False) ===")
    for m in metrics:
        print(
            f"[{m.experiment}] {m.variant:<18} rows={m.row_count:<3} "
            f"processed={m.total_bytes_processed:>9} B billed={m.total_bytes_billed:>9} B "
            f"source={m.source} job={m.job_id}"
        )

    red_a = compute_reduction_pct(m1_unopt.total_bytes_processed, m1_opt.total_bytes_processed)
    red_b = compute_reduction_pct(m30_unopt.total_bytes_processed, m30_opt.total_bytes_processed)
    print(f"\nReduction A (1-day live): {red_a:.2f}%")
    print(f"Reduction B (30-day multi-partition): {red_b:.2f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(run_benchmark())
