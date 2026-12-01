"""Async HTTP crawler client for Tiki Public Listing API."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from aiolimiter import AsyncLimiter
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception_type,
    stop_after_attempt,
    wait_random_exponential,
)
from tenacity.wait import wait_base

from src.common.config import load_yaml_config
from src.crawler.parser import compute_snapshot_date, extract_items, extract_paging


@dataclass(frozen=True)
class CategoryConfig:
    """Configuration for a single target category."""

    category_id: str
    url_key: str
    name: str
    tier: str
    sort_mode: str
    max_pages: int
    limit: int = 40


@dataclass(frozen=True)
class CrawlerConfig:
    """HTTP, rate-limit, retry, and circuit-breaker configuration."""

    api_url: str
    headers: dict[str, str]
    requests_per_second: float = 1.5
    max_concurrency: int = 3
    timeout_sec: float = 15.0
    max_retries: int = 4
    backoff_min_sec: float = 1.0
    backoff_max_sec: float = 20.0
    circuit_breaker_threshold: int = 5


@dataclass
class PageFetchResult:
    """Result of fetching a single listing page."""

    page: int
    status_code: int
    latency_ms: float
    items: list[dict[str, Any]]
    paging_total: int = 0
    last_page: int = 0
    error: str | None = None


@dataclass
class CrawlResult:
    """Aggregated result and metadata of a category crawl run."""

    category: CategoryConfig
    run_id: str
    crawled_at: datetime
    snapshot_date: str
    run_slot: str
    items: list[dict[str, Any]]
    metadata: dict[str, Any] = field(default_factory=dict)


class RetryableHTTPError(Exception):
    """Raised on HTTP 429 or 5xx responses that should be retried."""

    def __init__(self, status_code: int, retry_after: float | None = None) -> None:
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(f"HTTP {status_code} (retry_after={retry_after})")


class CircuitBreakerOpenError(Exception):
    """Raised when consecutive 429/403 responses reach the circuit breaker threshold."""


class _WaitWithRetryAfter(wait_base):
    """Respect `Retry-After` when provided; otherwise exponential backoff with jitter."""

    def __init__(self, backoff_min_sec: float, backoff_max_sec: float) -> None:
        self._backoff_max_sec = backoff_max_sec
        self._fallback = wait_random_exponential(
            multiplier=backoff_min_sec,
            max=backoff_max_sec,
        )

    def __call__(self, retry_state: RetryCallState) -> float:
        outcome = retry_state.outcome
        if outcome is not None and outcome.failed:
            exc = outcome.exception()
            if isinstance(exc, RetryableHTTPError) and exc.retry_after is not None:
                return min(max(exc.retry_after, 0.0), self._backoff_max_sec)
        return self._fallback(retry_state)


def _parse_retry_after(header_val: str | None) -> float | None:
    if not header_val:
        return None
    try:
        seconds = float(header_val.strip())
    except ValueError:
        return None
    return max(seconds, 0.0)


def load_crawler_config(config_dir: Path | None = None) -> CrawlerConfig:
    """Load `config/crawler.yaml` into a typed `CrawlerConfig`."""
    raw = load_yaml_config("crawler.yaml", config_dir=config_dir)
    headers = {str(k): str(v) for k, v in (raw.get("headers") or {}).items()}
    return CrawlerConfig(
        api_url=str(raw["api_url"]),
        headers=headers,
        requests_per_second=float(raw.get("requests_per_second", 1.5)),
        max_concurrency=int(raw.get("max_concurrency", 3)),
        timeout_sec=float(raw.get("timeout_sec", 15.0)),
        max_retries=int(raw.get("max_retries", 4)),
        backoff_min_sec=float(raw.get("backoff_min_sec", 1.0)),
        backoff_max_sec=float(raw.get("backoff_max_sec", 20.0)),
        circuit_breaker_threshold=int(raw.get("circuit_breaker_threshold", 5)),
    )


def load_categories_config(
    config_dir: Path | None = None,
) -> tuple[str, list[CategoryConfig]]:
    """Load `defaults.delivery_zone` and `categories` from `config/categories.yaml`."""
    raw = load_yaml_config("categories.yaml", config_dir=config_dir)
    defaults = raw.get("defaults") or {}
    default_limit = int(defaults.get("limit", 40))
    delivery_zone = str(defaults.get("delivery_zone", ""))

    categories: list[CategoryConfig] = []
    for entry in raw.get("categories") or []:
        categories.append(
            CategoryConfig(
                category_id=str(entry["category_id"]),
                url_key=str(entry["url_key"]),
                name=str(entry["name"]),
                tier=str(entry.get("tier", "standard")),
                sort_mode=str(entry.get("sort_mode", "top_seller")),
                max_pages=int(entry["max_pages"]),
                limit=int(entry.get("limit", default_limit)),
            )
        )
    return delivery_zone, categories


class TikiAsyncClient:
    """Rate-limited, retrying async client for Tiki's public listing endpoint."""

    def __init__(
        self,
        config: CrawlerConfig,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.config = config
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            headers=config.headers,
            timeout=config.timeout_sec,
        )
        self._limiter = AsyncLimiter(max_rate=config.requests_per_second, time_period=1.0)
        self._semaphore = asyncio.Semaphore(config.max_concurrency)
        self._consecutive_blocked = 0

    async def __aenter__(self) -> TikiAsyncClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def reset_circuit_breaker(self) -> None:
        """Reset consecutive 429/403 counter before starting a new category."""
        self._consecutive_blocked = 0

    def _record_blocked_status(self, status_code: int) -> None:
        self._consecutive_blocked += 1
        if self._consecutive_blocked >= self.config.circuit_breaker_threshold:
            raise CircuitBreakerOpenError(
                f"Circuit breaker tripped after {self._consecutive_blocked} "
                f"consecutive blocked responses (last status={status_code})."
            )

    async def fetch_page(
        self,
        category: CategoryConfig,
        page: int,
        delivery_zone: str,
    ) -> PageFetchResult:
        """Fetch one listing page with rate limiting, tenacity retry, and circuit breaker."""
        params: dict[str, Any] = {
            "limit": category.limit,
            "include": "advertisement",
            "aggregations": 2,
            "category": category.category_id,
            "urlKey": category.url_key,
            "page": page,
            "sort": category.sort_mode,
        }
        if delivery_zone:
            params["delivery_zone"] = delivery_zone

        wait_strategy = _WaitWithRetryAfter(
            backoff_min_sec=self.config.backoff_min_sec,
            backoff_max_sec=self.config.backoff_max_sec,
        )
        retrying = AsyncRetrying(
            reraise=True,
            stop=stop_after_attempt(self.config.max_retries + 1),
            wait=wait_strategy,
            retry=retry_if_exception_type(
                (httpx.TimeoutException, httpx.NetworkError, RetryableHTTPError)
            ),
        )

        async for attempt in retrying:
            with attempt:
                if self._consecutive_blocked >= self.config.circuit_breaker_threshold:
                    raise CircuitBreakerOpenError(
                        f"Circuit breaker already open ({self._consecutive_blocked} blocked)."
                    )

                async with self._semaphore:
                    async with self._limiter:
                        t0 = time.perf_counter()
                        resp = await self._client.get(
                            self.config.api_url,
                            params=params,
                            headers=self.config.headers,
                        )
                        latency_ms = (time.perf_counter() - t0) * 1000.0

                if resp.status_code == 200:
                    self._consecutive_blocked = 0
                    payload = resp.json()
                    items = extract_items(payload)
                    paging_total, last_page = extract_paging(payload)
                    return PageFetchResult(
                        page=page,
                        status_code=200,
                        latency_ms=latency_ms,
                        items=items,
                        paging_total=paging_total,
                        last_page=last_page,
                    )

                if resp.status_code == 429:
                    self._record_blocked_status(429)
                    retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
                    raise RetryableHTTPError(429, retry_after=retry_after)

                if resp.status_code == 403:
                    self._record_blocked_status(403)
                    return PageFetchResult(
                        page=page,
                        status_code=403,
                        latency_ms=latency_ms,
                        items=[],
                        error="HTTP 403 Forbidden",
                    )

                if 500 <= resp.status_code < 600:
                    raise RetryableHTTPError(resp.status_code)

                return PageFetchResult(
                    page=page,
                    status_code=resp.status_code,
                    latency_ms=latency_ms,
                    items=[],
                    error=f"HTTP {resp.status_code}",
                )

        raise RuntimeError("Unreachable retry loop exit")

    async def crawl_category(
        self,
        category: CategoryConfig,
        delivery_zone: str,
        run_slot: str,
        max_pages_override: int | None = None,
    ) -> CrawlResult:
        """Crawl pages `1..target_pages` for `category` and assemble raw items + metadata."""
        self.reset_circuit_breaker()
        crawled_at = datetime.now(UTC)
        snapshot_date = compute_snapshot_date(crawled_at)
        run_id = f"{category.category_id}_{snapshot_date}_{run_slot}_{uuid.uuid4().hex[:8]}"
        effective_max_pages = (
            max_pages_override if max_pages_override is not None else category.max_pages
        )

        page_results: dict[int, PageFetchResult] = {}
        status_counts: Counter[str] = Counter()
        latencies: list[float] = []
        circuit_breaker_tripped = False
        pages_requested = 1

        try:
            first_result = await self.fetch_page(category, page=1, delivery_zone=delivery_zone)
            page_results[1] = first_result
            status_counts[str(first_result.status_code)] += 1
            latencies.append(first_result.latency_ms)
        except CircuitBreakerOpenError:
            circuit_breaker_tripped = True
            status_counts["429_or_403_circuit_open"] += 1
            first_result = None
        except RetryableHTTPError as exc:
            status_counts[str(exc.status_code)] += 1
            first_result = PageFetchResult(
                page=1,
                status_code=exc.status_code,
                latency_ms=0.0,
                items=[],
                error=str(exc),
            )
            page_results[1] = first_result
        except httpx.HTTPError as exc:
            status_counts["network_error"] += 1
            first_result = PageFetchResult(
                page=1,
                status_code=0,
                latency_ms=0.0,
                items=[],
                error=str(exc),
            )
            page_results[1] = first_result

        paging_total = first_result.paging_total if first_result else 0
        last_page = first_result.last_page if first_result else 0

        if (
            first_result is not None
            and first_result.status_code == 200
            and not circuit_breaker_tripped
        ):
            target_pages = (
                min(effective_max_pages, last_page) if last_page > 0 else effective_max_pages
            )
            if target_pages > 1:
                remaining_pages = list(range(2, target_pages + 1))
                pages_requested += len(remaining_pages)
                tasks = [
                    self.fetch_page(category, page=p, delivery_zone=delivery_zone)
                    for p in remaining_pages
                ]
                outcomes = await asyncio.gather(*tasks, return_exceptions=True)
                for p, outcome in zip(remaining_pages, outcomes, strict=True):
                    if isinstance(outcome, CircuitBreakerOpenError):
                        circuit_breaker_tripped = True
                        status_counts["429_or_403_circuit_open"] += 1
                        page_results[p] = PageFetchResult(
                            page=p,
                            status_code=429,
                            latency_ms=0.0,
                            items=[],
                            error=str(outcome),
                        )
                    elif isinstance(outcome, RetryableHTTPError):
                        status_counts[str(outcome.status_code)] += 1
                        page_results[p] = PageFetchResult(
                            page=p,
                            status_code=outcome.status_code,
                            latency_ms=0.0,
                            items=[],
                            error=str(outcome),
                        )
                    elif isinstance(outcome, BaseException):
                        status_counts["network_error"] += 1
                        page_results[p] = PageFetchResult(
                            page=p,
                            status_code=0,
                            latency_ms=0.0,
                            items=[],
                            error=str(outcome),
                        )
                    else:
                        page_results[p] = outcome
                        status_counts[str(outcome.status_code)] += 1
                        latencies.append(outcome.latency_ms)

        items: list[dict[str, Any]] = []
        pages_succeeded = 0
        pages_failed = 0
        for p in sorted(page_results):
            res = page_results[p]
            if res.status_code == 200:
                pages_succeeded += 1
                items.extend(res.items)
            else:
                pages_failed += 1

        if circuit_breaker_tripped and first_result is None:
            pages_failed = max(pages_failed, 1)

        expected_items = (
            min(paging_total, effective_max_pages * category.limit) if paging_total > 0 else 0
        )
        unique_product_ids = len({item.get("id") for item in items if item.get("id") is not None})
        coverage_rate = (
            round(unique_product_ids / expected_items, 4) if expected_items > 0 else 0.0
        )
        avg_latency_ms = round(sum(latencies) / len(latencies), 2) if latencies else 0.0

        metadata: dict[str, Any] = {
            "run_id": run_id,
            "category_id": category.category_id,
            "category_name": category.name,
            "url_key": category.url_key,
            "sort_mode": category.sort_mode,
            "delivery_zone": delivery_zone,
            "run_slot": run_slot,
            "crawled_at": crawled_at.isoformat(),
            "snapshot_date": snapshot_date,
            "api_url": self.config.api_url,
            "limit": category.limit,
            "max_pages_configured": effective_max_pages,
            "pages_requested": pages_requested,
            "pages_succeeded": pages_succeeded,
            "pages_failed": pages_failed,
            "http_status_counts": dict(status_counts),
            "avg_latency_ms": avg_latency_ms,
            "paging_total": paging_total,
            "last_page": last_page,
            "expected_items": expected_items,
            "items_collected": len(items),
            "unique_product_ids": unique_product_ids,
            "coverage_rate": coverage_rate,
            "circuit_breaker_tripped": circuit_breaker_tripped,
        }

        return CrawlResult(
            category=category,
            run_id=run_id,
            crawled_at=crawled_at,
            snapshot_date=snapshot_date,
            run_slot=run_slot,
            items=items,
            metadata=metadata,
        )
