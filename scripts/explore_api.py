"""Explore Tiki Public Listing API across the 5 target categories (Task 2.1)."""

from __future__ import annotations

import json
import time
from collections import Counter
from dataclasses import dataclass
from typing import Any

import requests

API_URL = "https://tiki.vn/api/personalish/v1/blocks/listings"

CATEGORIES = [
    ("1815", "thiet-bi-kts-phu-kien-so", "Thiết Bị Số - Phụ Kiện Số", "hot"),
    ("1520", "lam-dep-suc-khoe", "Làm Đẹp - Sức Khỏe", "hot"),
    ("1789", "dien-thoai-may-tinh-bang", "Điện Thoại - Máy Tính Bảng", "standard"),
    ("1846", "laptop-may-vi-tinh-linh-kien", "Laptop - Máy Vi Tính - Linh Kiện", "standard"),
    ("1883", "nha-cua-doi-song", "Nhà Cửa - Đời Sống", "standard"),
]

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json",
}


@dataclass(frozen=True)
class ProbeConfig:
    """Parameters for polite API probing."""

    limit: int = 40
    pages: int = 3
    sleep_sec: float = 0.8
    timeout_sec: int = 15


def is_ad_item(item: dict[str, Any]) -> bool:
    """Detect whether a listing item is sponsored/ad from API fields."""
    if item.get("advertisement"):
        return True
    if item.get("is_ad"):
        return True
    for imp in item.get("impression_info") or []:
        if not isinstance(imp, dict):
            continue
        meta = imp.get("metadata") or {}
        if meta.get("is_ad") or meta.get("ad_id") or imp.get("type") == "ad":
            return True
    for badge in item.get("badges_new") or []:
        if isinstance(badge, dict) and badge.get("code") in {"is_ad", "sponsored"}:
            return True
    return False


def fetch_page(
    session: requests.Session,
    category_id: str,
    url_key: str,
    page: int,
    sort_mode: str,
    limit: int = 40,
    delivery_zone: str | None = None,
    timeout_sec: int = 15,
) -> tuple[int, float, dict[str, Any]]:
    """Fetch a single listing page and return (status_code, latency_ms, payload)."""
    params: dict[str, Any] = {
        "limit": limit,
        "include": "advertisement",
        "aggregations": 2,
        "category": category_id,
        "urlKey": url_key,
        "page": page,
        "sort": sort_mode,
    }
    if delivery_zone:
        params["delivery_zone"] = delivery_zone

    t0 = time.perf_counter()
    resp = session.get(API_URL, params=params, headers=HEADERS, timeout=timeout_sec)
    latency_ms = (time.perf_counter() - t0) * 1000.0
    payload = resp.json() if resp.status_code == 200 else {}
    return resp.status_code, latency_ms, payload


def probe_all(cfg: ProbeConfig = ProbeConfig()) -> None:
    """Run Task 2.1 measurements across 5 categories and print a structured report."""
    session = requests.Session()

    all_badge_new: Counter[str] = Counter()
    all_badge_v3: Counter[str] = Counter()
    all_badge_legacy: Counter[str] = Counter()
    all_seller_types: Counter[str] = Counter()
    all_imp_meta_keys: Counter[str] = Counter()
    seller_1_samples: list[dict[str, Any]] = []
    ad_samples: list[dict[str, Any]] = []
    top_keys_union: set[str] = set()
    item_keys_union: set[str] = set()

    print("=== 1. CATEGORY x SORT_MODE PROBE (pages 1..3, limit=40) ===")
    header = (
        f"{'Cat':<5} {'Tier':<8} {'Sort':<10} {'HTTP':<9} {'ms':>6} "
        f"{'Total':>7} {'LastPg':>6} {'Items':>5} {'Uniq':>5} "
        f"{'List0%':>6} {'QS!=null%':>9} {'AdTop20':>7} {'AdAll':>6}"
    )
    print(header)
    print("-" * len(header))

    for cat_id, url_key, _name, tier in CATEGORIES:
        for sort_mode in ("default", "top_seller"):
            statuses: list[int] = []
            latencies: list[float] = []
            items: list[dict[str, Any]] = []
            paging_total = 0
            last_page = 0

            for page in range(1, cfg.pages + 1):
                status, ms, payload = fetch_page(
                    session,
                    cat_id,
                    url_key,
                    page,
                    sort_mode,
                    limit=cfg.limit,
                    timeout_sec=cfg.timeout_sec,
                )
                statuses.append(status)
                latencies.append(ms)
                if status == 200 and payload:
                    top_keys_union.update(payload.keys())
                    paging = payload.get("paging") or {}
                    if page == 1:
                        paging_total = int(paging.get("total") or 0)
                        last_page = int(paging.get("last_page") or 0)
                    page_items = payload.get("data") or []
                    items.extend(page_items)
                time.sleep(cfg.sleep_sec)

            n = len(items)
            uniq = len({it.get("id") for it in items if it.get("id") is not None})
            list0_pct = (
                sum(1 for it in items if (it.get("list_price") or 0) == 0) / n * 100.0 if n else 0.0
            )
            qs_pct = (
                sum(1 for it in items if it.get("quantity_sold") is not None) / n * 100.0
                if n
                else 0.0
            )
            top20 = items[:20]
            ad_top20 = sum(1 for it in top20 if is_ad_item(it))
            ad_all = sum(1 for it in items if is_ad_item(it))
            avg_ms = sum(latencies) / len(latencies) if latencies else 0.0
            ok_count = sum(1 for s in statuses if s == 200)

            print(
                f"{cat_id:<5} {tier:<8} {sort_mode:<10} "
                f"{ok_count}/{len(statuses):<6} {avg_ms:6.1f} "
                f"{paging_total:7d} {last_page:6d} {n:5d} {uniq:5d} "
                f"{list0_pct:5.1f}% {qs_pct:8.1f}% "
                f"{ad_top20:>2d}/{len(top20):<4d} {ad_all:>2d}/{n:<3d}"
            )

            for it in items:
                item_keys_union.update(it.keys())
                all_seller_types[str(it.get("seller_type"))] += 1
                for b in it.get("badges_new") or []:
                    if isinstance(b, dict):
                        all_badge_new[str(b.get("code"))] += 1
                for b in it.get("badges_v3") or []:
                    if isinstance(b, dict):
                        all_badge_v3[str(b.get("code"))] += 1
                for b in it.get("badges") or []:
                    if isinstance(b, dict):
                        all_badge_legacy[str(b.get("code"))] += 1
                for imp in it.get("impression_info") or []:
                    if isinstance(imp, dict) and isinstance(imp.get("metadata"), dict):
                        for k in imp["metadata"].keys():
                            all_imp_meta_keys[k] += 1
                if it.get("seller_id") == 1 and len(seller_1_samples) < 3:
                    seller_1_samples.append(
                        {
                            "id": it.get("id"),
                            "name": (it.get("name") or "")[:60],
                            "seller_id": it.get("seller_id"),
                            "seller_type": it.get("seller_type"),
                            "seller": it.get("seller"),
                            "badges_new": [b.get("code") for b in (it.get("badges_new") or [])],
                        }
                    )
                if is_ad_item(it) and len(ad_samples) < 3:
                    ad_samples.append(
                        {
                            "cat": cat_id,
                            "sort": sort_mode,
                            "id": it.get("id"),
                            "advertisement": it.get("advertisement"),
                            "impression_info": it.get("impression_info"),
                        }
                    )

    print("\n=== 2. SELLER & BADGE DISCOVERY (U4 & U5) ===")
    print("seller_type values:", dict(all_seller_types))
    print("badges_new codes:", dict(all_badge_new))
    print("badges_v3 codes:", dict(all_badge_v3))
    print("badges legacy codes:", dict(all_badge_legacy))
    print("impression_info.metadata keys:", dict(all_imp_meta_keys))
    print("seller_id == 1 samples:", json.dumps(seller_1_samples, ensure_ascii=False))
    print("ad_samples:", json.dumps(ad_samples, ensure_ascii=False))

    print("\n=== 3. DELIVERY ZONE CHECK (U1 on category 1789, top_seller p1) ===")
    hcm_zone = json.dumps(
        {
            "city": "Hồ Chí Minh",
            "district": "Quận 1",
            "ward": "Phường Bến Nghé",
            "region": "79",
        },
        ensure_ascii=False,
    )
    hn_zone = json.dumps(
        {
            "city": "Hà Nội",
            "district": "Quận Hoàn Kiếm",
            "ward": "Phường Hàng Trống",
            "region": "01",
        },
        ensure_ascii=False,
    )
    s1, _, p_hcm = fetch_page(
        session, "1789", "dien-thoai-may-tinh-bang", 1, "top_seller", delivery_zone=hcm_zone
    )
    time.sleep(cfg.sleep_sec)
    s2, _, p_hn = fetch_page(
        session, "1789", "dien-thoai-may-tinh-bang", 1, "top_seller", delivery_zone=hn_zone
    )
    hcm_map = {it["id"]: (it.get("price"), it.get("availability")) for it in p_hcm.get("data", [])}
    hn_map = {it["id"]: (it.get("price"), it.get("availability")) for it in p_hn.get("data", [])}
    common_ids = set(hcm_map) & set(hn_map)
    diffs = [pid for pid in common_ids if hcm_map[pid] != hn_map[pid]]
    print(
        f"HCM status={s1} ({len(hcm_map)} items), HN status={s2} ({len(hn_map)} items), "
        f"overlap={len(common_ids)}, price_or_avail_diffs={len(diffs)}"
    )

    print("\n=== 4. SCHEMA KEYS ===")
    print("top_keys:", sorted(top_keys_union))
    print("item_keys:", sorted(item_keys_union))


if __name__ == "__main__":
    probe_all()
