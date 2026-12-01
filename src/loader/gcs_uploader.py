"""Process raw partitions into Parquet/DLQ/Drift and upload idempotently to GCS."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from src.common.config import PROJECT_ROOT, get_settings
from src.crawler.parser import resolve_data_root
from src.loader.parquet_writer import (
    ProcessPartitionResult,
    discover_raw_partitions,
    process_raw_partition,
)


def build_gcs_blob_path(local_path: Path, data_root: Path) -> str:
    """Compute the POSIX GCS object key relative to `data_root`."""
    return local_path.resolve().relative_to(data_root.resolve()).as_posix()


def resolve_credentials_path(cred_path: str) -> Path:
    """Resolve GCP Service Account path across Docker (`/opt/airflow/secrets/...`) and Windows."""
    raw = Path(cred_path)
    if raw.exists():
        return raw
    rel_candidate = PROJECT_ROOT / cred_path
    if rel_candidate.exists():
        return rel_candidate
    secrets_candidate = PROJECT_ROOT / "secrets" / raw.name
    if secrets_candidate.exists():
        return secrets_candidate
    return raw


class GCSUploader:
    """Idempotent uploader for `raw/`, `processed/`, `rejected/`, and `ops/` artifacts."""

    def __init__(
        self,
        bucket_name: str,
        *,
        credentials_path: Path | None = None,
        storage_client: Any | None = None,
    ) -> None:
        self.bucket_name = bucket_name
        if storage_client is not None:
            self._client = storage_client
        else:
            from google.cloud import storage

            if credentials_path is not None:
                self._client = storage.Client.from_service_account_json(str(credentials_path))
            else:
                self._client = storage.Client()
        self._bucket = self._client.bucket(bucket_name)

    def upload_file(self, local_path: Path, blob_path: str) -> str:
        """Upload `local_path` to `gs://<bucket_name>/<blob_path>` (overwriting safely)."""
        if not local_path.exists():
            raise FileNotFoundError(f"Cannot upload missing file: {local_path}")
        blob = self._bucket.blob(blob_path)
        blob.upload_from_filename(str(local_path))
        return f"gs://{self.bucket_name}/{blob_path}"


def process_and_upload_partition(
    raw_dir: Path,
    data_root: Path,
    uploader: GCSUploader | None,
    *,
    dry_run: bool = False,
) -> tuple[ProcessPartitionResult, list[str]]:
    """Validate/convert one raw partition and upload all resulting artifacts to GCS."""
    result = process_raw_partition(raw_dir=raw_dir, data_root=data_root)

    artifacts: list[Path] = [result.raw_jsonl_path]
    if result.metadata_path.exists():
        artifacts.append(result.metadata_path)
    artifacts.append(result.parquet_path)
    if result.rejected_path is not None and result.rejected_path.exists():
        artifacts.append(result.rejected_path)
    if result.drift_path.exists():
        artifacts.append(result.drift_path)

    uploaded_uris: list[str] = []
    for local_file in artifacts:
        blob_path = build_gcs_blob_path(local_file, data_root)
        if dry_run or uploader is None:
            uploaded_uris.append(f"dry-run://{blob_path}")
        else:
            uploaded_uris.append(uploader.upload_file(local_file, blob_path))

    return result, uploaded_uris


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for `python -m src.loader.gcs_uploader`."""
    parser = argparse.ArgumentParser(
        description="Validate raw JSONL.gz -> Snappy Parquet + DLQ + Drift and upload to GCS",
    )
    parser.add_argument("--category", default=None, help="Filter by category_id (e.g. 1789)")
    parser.add_argument("--date", default=None, help="Filter by snapshot_date (YYYY-MM-DD)")
    parser.add_argument("--slot", default=None, help="Filter by run_slot (e.g. 1400, daily)")
    parser.add_argument(
        "--all",
        action="store_true",
        help="Process and upload all discovered raw partitions matching any filters",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run validation and Parquet/DLQ/Drift generation locally without uploading to GCS",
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
        print(f"No raw partitions found under {data_root / 'raw'} matching filters.")
        return 1

    uploader: GCSUploader | None = None
    if not args.dry_run:
        cred_path = resolve_credentials_path(settings.google_application_credentials)
        uploader = GCSUploader(
            bucket_name=settings.gcs_bucket_name,
            credentials_path=cred_path if cred_path.exists() else None,
        )

    for raw_dir in partitions:
        res, uris = process_and_upload_partition(
            raw_dir=raw_dir,
            data_root=data_root,
            uploader=uploader,
            dry_run=args.dry_run,
        )
        print(
            f"[loader] cat={res.category_id} date={res.snapshot_date} slot={res.run_slot} "
            f"raw={res.raw_count} valid={res.valid_count} dedup={res.dedup_count} "
            f"rejected={res.rejected_count} drift={res.drift_count} "
            f"uploaded={len(uris)} -> {res.parquet_path}"
        )
        for uri in uris:
            print(f"  - {uri}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
