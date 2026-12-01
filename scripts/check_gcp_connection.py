"""Verify GCS + BigQuery connectivity, dataset availability, and region alignment."""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

from src.common.config import PROJECT_ROOT, get_settings

EXPECTED_DATASETS = (
    "tiki_raw",
    "tiki_staging",
    "tiki_intermediate",
    "tiki_marts",
    "tiki_dev",
)


def normalize_location(location: str) -> str:
    """Normalize a GCP region/location string for case-insensitive comparison."""
    return location.strip().lower()


def regions_match(gcs_location: str, bq_location: str) -> bool:
    """Return True if GCS bucket location matches BigQuery location."""
    return normalize_location(gcs_location) == normalize_location(bq_location)


def resolve_credentials_path(cred_path: str) -> Path:
    """Resolve credential path (relative paths are resolved under PROJECT_ROOT)."""
    path = Path(cred_path)
    if not path.is_absolute():
        return PROJECT_ROOT / path
    return path


def run_gcp_check() -> int:
    """Run GCS upload/delete, BigQuery SELECT 1, dataset, and region-match checks."""
    try:
        from google.api_core.exceptions import Forbidden, NotFound
        from google.cloud import bigquery, storage
    except ImportError as exc:
        print(
            "Missing GCP SDK packages. Install google-cloud-storage and "
            f"google-cloud-bigquery first ({exc}).",
            file=sys.stderr,
        )
        return 1

    settings = get_settings()
    cred_path = resolve_credentials_path(settings.google_application_credentials)
    if not cred_path.exists():
        print(
            f"Credentials file not found at '{cred_path}'. "
            "Place your Service Account JSON there and set GOOGLE_APPLICATION_CREDENTIALS in .env.",
            file=sys.stderr,
        )
        return 1

    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(cred_path)

    # 1. GCS Check
    storage_client = storage.Client(project=settings.gcp_project_id)
    bucket = storage_client.bucket(settings.gcs_bucket_name)
    probe_name = f"_healthcheck/gcp_check_{uuid.uuid4().hex[:8]}.txt"
    blob = bucket.blob(probe_name)
    try:
        blob.upload_from_string("ok", content_type="text/plain")
        if not blob.exists():
            print("GCS: FAIL (probe blob not found after upload)", file=sys.stderr)
            return 1
    finally:
        if blob.exists():
            blob.delete()

    try:
        bucket.reload()
    except Forbidden:
        print(
            "GCS: FAIL (403 Forbidden reading bucket metadata/location). "
            "Grant 'Storage Legacy Bucket Reader' (or 'Storage Bucket Viewer') "
            f"on bucket '{settings.gcs_bucket_name}' to the Service Account.",
            file=sys.stderr,
        )
        return 1

    gcs_location = bucket.location or ""
    print(f"GCS: OK (bucket={settings.gcs_bucket_name}, location={gcs_location})")

    # 2. BigQuery Check
    bq_client = bigquery.Client(project=settings.gcp_project_id, location=settings.bq_location)
    rows = list(bq_client.query("SELECT 1 AS ok").result())
    if not rows or rows[0]["ok"] != 1:
        print("BigQuery: FAIL (SELECT 1 returned unexpected result)", file=sys.stderr)
        return 1

    found_datasets = 0
    for ds_name in EXPECTED_DATASETS:
        try:
            ds = bq_client.get_dataset(ds_name)
            found_datasets += 1
            if not regions_match(ds.location or "", settings.bq_location):
                print(
                    f"WARNING: Dataset '{ds_name}' is in '{ds.location}', "
                    f"expected '{settings.bq_location}'.",
                    file=sys.stderr,
                )
        except NotFound:
            print(f"WARNING: BigQuery dataset '{ds_name}' not found.", file=sys.stderr)

    print(
        f"BigQuery: OK (project={settings.gcp_project_id}, "
        f"location={settings.bq_location}, "
        f"datasets_found={found_datasets}/{len(EXPECTED_DATASETS)})"
    )

    # 3. Region Match Check
    if regions_match(gcs_location, settings.bq_location):
        print(f"Region match: OK ({gcs_location} == {settings.bq_location})")
        return 0

    print(
        f"Region match: FAIL (GCS={gcs_location} != BQ={settings.bq_location})",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(run_gcp_check())
