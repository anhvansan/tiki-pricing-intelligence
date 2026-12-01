"""CLI entrypoint for running the async Tiki crawler and saving raw `.jsonl.gz`."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
from pathlib import Path

from src.common.config import get_settings
from src.crawler.client import (
    CategoryConfig,
    CrawlResult,
    TikiAsyncClient,
    load_categories_config,
    load_crawler_config,
)
from src.crawler.parser import (
    build_raw_output_dir,
    resolve_data_root,
    write_jsonl_gz,
    write_metadata,
)


def _select_categories(
    categories: list[CategoryConfig],
    selector: str,
) -> list[CategoryConfig]:
    if selector.lower() == "all":
        return categories
    requested_ids = {part.strip() for part in selector.split(",") if part.strip()}
    selected = [cat for cat in categories if cat.category_id in requested_ids]
    if not selected:
        available = ", ".join(cat.category_id for cat in categories)
        raise ValueError(f"Unknown category '{selector}'. Available: {available}, all")
    return selected


async def run_crawl(
    category_selector: str,
    run_slot: str,
    data_root: Path,
    max_pages_override: int | None = None,
    config_dir: Path | None = None,
) -> list[CrawlResult]:
    """Run async crawl for selected categories and persist raw JSONL.gz + metadata."""
    crawler_cfg = load_crawler_config(config_dir=config_dir)
    delivery_zone, all_categories = load_categories_config(config_dir=config_dir)
    targets = _select_categories(all_categories, category_selector)

    results: list[CrawlResult] = []
    async with TikiAsyncClient(crawler_cfg) as client:
        for category in targets:
            result = await client.crawl_category(
                category=category,
                delivery_zone=delivery_zone,
                run_slot=run_slot,
                max_pages_override=max_pages_override,
            )
            out_dir = build_raw_output_dir(
                data_root=data_root,
                category_id=category.category_id,
                snapshot_date=result.snapshot_date,
                run_slot=run_slot,
            )
            jsonl_path = out_dir / "listings.jsonl.gz"
            metadata_path = out_dir / "_metadata.json"

            row_count, file_sha256 = write_jsonl_gz(result.items, jsonl_path)
            result.metadata["output_file"] = str(jsonl_path)
            result.metadata["rows_written"] = row_count
            result.metadata["file_sha256"] = file_sha256
            write_metadata(result.metadata, metadata_path)

            results.append(result)
    return results


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for `python -m src.crawler.run`."""
    parser = argparse.ArgumentParser(
        description="Crawl Tiki Public Listing API and write raw .jsonl.gz + _metadata.json",
    )
    parser.add_argument(
        "--category",
        required=True,
        help="Category ID (e.g. 1789, 1815), comma-separated IDs, or 'all'",
    )
    parser.add_argument(
        "--slot",
        default="daily",
        help="Run slot label (e.g. 0830, 1230, 1830, 2230, daily)",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="Optional override for max_pages configured in categories.yaml",
    )
    parser.add_argument(
        "--data-root",
        type=Path,
        default=None,
        help="Optional override for DATA_ROOT output directory",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI main function."""
    args = parse_args(argv)
    settings = get_settings()
    data_root = args.data_root or resolve_data_root(settings.data_root)

    results = asyncio.run(
        run_crawl(
            category_selector=args.category,
            run_slot=args.slot,
            data_root=data_root,
            max_pages_override=args.max_pages,
        )
    )

    for res in results:
        meta = res.metadata
        print(
            f"[cat={meta['category_id']}] snapshot={meta['snapshot_date']} "
            f"slot={meta['run_slot']} pages={meta['pages_succeeded']}/{meta['pages_requested']} "
            f"items={meta['items_collected']} "
            f"uniq={meta['unique_product_ids']}/{meta['expected_items']} "
            f"coverage={meta['coverage_rate']:.2%} statuses={meta['http_status_counts']} "
            f"cb_tripped={meta['circuit_breaker_tripped']} -> {meta['output_file']}"
        )

    any_failed = any(
        res.metadata["pages_succeeded"] == 0 or res.metadata["circuit_breaker_tripped"]
        for res in results
    )
    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
