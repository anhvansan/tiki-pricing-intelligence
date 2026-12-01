"""Mock HTTP and parser unit tests for the async Tiki crawler (R11)."""

from __future__ import annotations

import gzip
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import respx

from src.crawler.client import (
    CategoryConfig,
    CrawlerConfig,
    TikiAsyncClient,
    load_categories_config,
    load_crawler_config,
)
from src.crawler.parser import (
    build_raw_output_dir,
    compute_snapshot_date,
    resolve_data_root,
    write_jsonl_gz,
)
from src.crawler.run import run_crawl

FIXTURE_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "page_001.json"


def _load_fixture_payload() -> dict:
    with FIXTURE_PATH.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _fast_crawler_config(**overrides: object) -> CrawlerConfig:
    base = CrawlerConfig(
        api_url="https://tiki.vn/api/personalish/v1/blocks/listings",
        headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
        requests_per_second=100.0,
        max_concurrency=3,
        timeout_sec=5.0,
        max_retries=2,
        backoff_min_sec=0.01,
        backoff_max_sec=0.05,
        circuit_breaker_threshold=5,
    )
    return CrawlerConfig(**{**base.__dict__, **overrides})


def _sample_category(max_pages: int = 2) -> CategoryConfig:
    return CategoryConfig(
        category_id="1789",
        url_key="dien-thoai-may-tinh-bang",
        name="Điện Thoại - Máy Tính Bảng",
        tier="standard",
        sort_mode="top_seller",
        max_pages=max_pages,
        limit=40,
    )


def test_parser_helpers(tmp_path: Path) -> None:
    """Verify VN timezone date conversion, WSL path resolution, and JSONL.gz roundtrip."""
    utc_late = datetime(2026, 12, 1, 18, 0, 0, tzinfo=UTC)
    assert compute_snapshot_date(utc_late) == "2026-12-02"

    utc_early = datetime(2026, 12, 1, 16, 59, 59, tzinfo=UTC)
    assert compute_snapshot_date(utc_early) == "2026-12-01"

    wsl_path = Path("/mnt/d/docker_data/tiki_intel")
    resolved = resolve_data_root(wsl_path)
    if os.name == "nt":
        assert resolved == Path("D:/docker_data/tiki_intel")
    else:
        assert resolved == wsl_path

    out_dir = build_raw_output_dir(tmp_path, "1789", "2026-12-01", "0830")
    out_file = out_dir / "listings.jsonl.gz"
    sample_items = [{"id": 1, "name": "Sản phẩm A"}, {"id": 2, "name": "Sản phẩm B"}]
    row_count, sha_hex = write_jsonl_gz(sample_items, out_file)

    assert row_count == 2
    assert len(sha_hex) == 64
    with gzip.open(out_file, "rt", encoding="utf-8") as gz_fh:
        loaded = [json.loads(line) for line in gz_fh]
    assert loaded == sample_items


def test_load_configs() -> None:
    """Ensure config/crawler.yaml and config/categories.yaml load cleanly per ADR-004."""
    crawler_cfg = load_crawler_config()
    assert crawler_cfg.headers["User-Agent"] == "Mozilla/5.0"
    assert crawler_cfg.headers["Accept"] == "application/json"
    assert crawler_cfg.requests_per_second <= 2.0

    delivery_zone, categories = load_categories_config()
    assert "Hồ Chí Minh" in delivery_zone
    assert len(categories) == 5
    cat_1789 = next(c for c in categories if c.category_id == "1789")
    assert cat_1789.max_pages == 3
    assert cat_1789.sort_mode == "top_seller"


@pytest.mark.asyncio
@respx.mock
async def test_crawl_category_happy_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Mock 2 pages using page_001.json and verify headers, params, JSONL.gz, and metadata."""
    page1_payload = _load_fixture_payload()
    page1_payload["paging"] = {"total": 80, "last_page": 2, "current_page": 1, "per_page": 40}

    page2_payload = {
        "data": [
            {**item, "id": item["id"] + 10_000_000} for item in page1_payload["data"]
        ],
        "paging": {"total": 80, "last_page": 2, "current_page": 2, "per_page": 40},
    }

    route = respx.get("https://tiki.vn/api/personalish/v1/blocks/listings").mock(
        side_effect=[
            httpx.Response(200, json=page1_payload),
            httpx.Response(200, json=page2_payload),
        ]
    )

    cfg = _fast_crawler_config()
    monkeypatch.setattr("src.crawler.run.load_crawler_config", lambda config_dir=None: cfg)

    results = await run_crawl(
        category_selector="1789",
        run_slot="0830",
        data_root=tmp_path,
        max_pages_override=2,
    )

    assert len(results) == 1
    result = results[0]
    assert route.call_count == 2

    first_req = route.calls[0].request
    assert first_req.headers["User-Agent"] == "Mozilla/5.0"
    assert first_req.headers["Accept"] == "application/json"
    assert "delivery_zone" in first_req.url.params
    assert "Hồ Chí Minh" in first_req.url.params["delivery_zone"]

    meta = result.metadata
    assert meta["pages_requested"] == 2
    assert meta["pages_succeeded"] == 2
    assert meta["pages_failed"] == 0
    assert meta["items_collected"] == 80
    assert meta["unique_product_ids"] == 80
    assert meta["coverage_rate"] == 1.0
    assert meta["circuit_breaker_tripped"] is False

    out_dir = build_raw_output_dir(tmp_path, "1789", result.snapshot_date, "0830")
    jsonl_path = out_dir / "listings.jsonl.gz"
    meta_path = out_dir / "_metadata.json"
    assert jsonl_path.exists()
    assert meta_path.exists()

    with gzip.open(jsonl_path, "rt", encoding="utf-8") as gz_fh:
        lines = [json.loads(line) for line in gz_fh]
    assert len(lines) == 80
    assert lines[0]["id"] == page1_payload["data"][0]["id"]


@pytest.mark.asyncio
@respx.mock
async def test_retry_on_429_respects_retry_after() -> None:
    """Verify 429 with Retry-After is retried and succeeds on subsequent 200."""
    payload = _load_fixture_payload()
    payload["paging"] = {"total": 40, "last_page": 1, "current_page": 1, "per_page": 40}

    route = respx.get("https://tiki.vn/api/personalish/v1/blocks/listings").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0.01"}),
            httpx.Response(200, json=payload),
        ]
    )

    cfg = _fast_crawler_config()
    async with TikiAsyncClient(cfg) as client:
        result = await client.crawl_category(
            category=_sample_category(max_pages=1),
            delivery_zone='{"city":"Hồ Chí Minh"}',
            run_slot="test",
        )

    assert route.call_count == 2
    assert result.metadata["pages_succeeded"] == 1
    assert result.metadata["items_collected"] == 40
    assert result.metadata["circuit_breaker_tripped"] is False


@pytest.mark.asyncio
@respx.mock
async def test_retry_on_500_then_success() -> None:
    """Verify HTTP 500 triggers exponential backoff retry and recovers on 200."""
    payload = _load_fixture_payload()
    payload["paging"] = {"total": 40, "last_page": 1, "current_page": 1, "per_page": 40}

    route = respx.get("https://tiki.vn/api/personalish/v1/blocks/listings").mock(
        side_effect=[
            httpx.Response(500),
            httpx.Response(200, json=payload),
        ]
    )

    cfg = _fast_crawler_config()
    async with TikiAsyncClient(cfg) as client:
        result = await client.crawl_category(
            category=_sample_category(max_pages=1),
            delivery_zone='{"city":"Hồ Chí Minh"}',
            run_slot="test",
        )

    assert route.call_count == 2
    assert result.metadata["pages_succeeded"] == 1
    assert result.metadata["items_collected"] == 40


@pytest.mark.asyncio
@respx.mock
async def test_circuit_breaker_trips_after_consecutive_429() -> None:
    """Verify consecutive 429 responses trip the circuit breaker and stop early."""
    route = respx.get("https://tiki.vn/api/personalish/v1/blocks/listings").mock(
        return_value=httpx.Response(429, headers={"Retry-After": "0.01"})
    )

    cfg = _fast_crawler_config(max_retries=5, circuit_breaker_threshold=3)
    async with TikiAsyncClient(cfg) as client:
        result = await client.crawl_category(
            category=_sample_category(max_pages=5),
            delivery_zone='{"city":"Hồ Chí Minh"}',
            run_slot="test",
        )

    assert route.call_count == 3
    assert result.metadata["circuit_breaker_tripped"] is True
    assert result.metadata["pages_succeeded"] == 0
    assert result.metadata["items_collected"] == 0
