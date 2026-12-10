#!/usr/bin/env python3
"""
Contarmarket Wholesale Catalog Scraper (Token-Optimized + 429 Auto-Retry)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Discovers Contarmarket product URLs via sitemaps / category pages, extracts UPC/GTIN/MPN
  and wholesale pack pricing, caches metadata in /app/data/contarmarket_upc_cache.json,
  queries Keepa API using history=0 (1 token/UPC) with automatic HTTP 429 refill backoff,
  and enforces the 15% ROI & $500/mo Our-Share viability gate before pushing to Code.gs.
"""

import argparse
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional
import xml.etree.ElementTree as ET
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
BASE_SITE = "https://contarmarket.com"
CACHE_FILE = Path("/app/data/contarmarket_upc_cache.json")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
}


def load_cache() -> Dict[str, Dict[str, Any]]:
    if CACHE_FILE.exists():
        try:
            data = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def save_cache(cache: Dict[str, Dict[str, Any]]) -> None:
    try:
        CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        CACHE_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save Contarmarket cache: {exc}")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


def discover_product_urls() -> List[str]:
    """Discover Contarmarket product URLs from sitemap.xml or storefront collections."""
    urls: set[str] = set()
    sitemap_candidates = [f"{BASE_SITE}/sitemap.xml", f"{BASE_SITE}/sitemap_index.xml"]
    visited_sitemaps: set[str] = set()

    while sitemap_candidates:
        sm_url = sitemap_candidates.pop(0)
        if sm_url in visited_sitemaps:
            continue
        visited_sitemaps.add(sm_url)
        try:
            resp = requests.get(sm_url, headers=HEADERS, timeout=25)
            if resp.status_code != 200:
                continue
            root = ET.fromstring(resp.content)
            for elem in root.iter():
                tag = elem.tag.split("}")[-1].lower()
                if tag == "loc" and elem.text:
                    loc = elem.text.strip()
                    if loc.endswith(".xml") or "sitemap" in loc.lower():
                        if loc not in visited_sitemaps:
                            sitemap_candidates.append(loc)
                    elif "/products/" in loc or "/product/" in loc:
                        urls.add(loc.split("?")[0])
        except Exception as exc:
            print(f"[WARN] Sitemap fetch issue on {sm_url}: {exc}")

    # Fallback: Shopify/storefront collections pagination if sitemaps returned fewer URLs
    if len(urls) < 50:
        for pg in range(1, 35):
            try:
                r = requests.get(f"{BASE_SITE}/collections/all?page={pg}", headers=HEADERS, timeout=20)
                if r.status_code != 200:
                    break
                found = re.findall(r'href="(/products/[^"#?]+)"', r.text)
                before = len(urls)
                for path in found:
                    urls.add(BASE_SITE + path)
                if len(urls) == before:
                    break
            except Exception:
                break

    print(f"[INFO] Contarmarket discovered {len(urls)} product URLs")
    return sorted(urls)


def parse_product_html(url: str, html: str) -> Optional[Dict[str, Any]]:
    """Extract UPC/GTIN, SKU/MPN, title, brand, price, and stock from JSON-LD / HTML."""
    ld_blocks = re.findall(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', html, re.S | re.I)
    title = ""
    brand = ""
    sku = ""
    mpn = ""
    upc = ""
    price = 0.0
    in_stock = True

    for raw_ld in ld_blocks:
        try:
            obj = json.loads(raw_ld.strip())
            items = obj if isinstance(obj, list) else [obj]
            for it in items:
                if str(it.get("@type") or "").lower() == "product":
                    title = str(it.get("name") or title).strip()
                    b = it.get("brand")
                    if isinstance(b, dict):
                        brand = str(b.get("name") or brand).strip()
                    elif isinstance(b, str):
                        brand = b.strip()
                    sku = str(it.get("sku") or sku).strip()
                    mpn = str(it.get("mpn") or mpn).strip()
                    for g_key in ("gtin12", "gtin13", "gtin14", "gtin", "upc", "barcode"):
                        if it.get(g_key):
                            upc = normalize_upc(it.get(g_key))
                            if upc:
                                break
                    offers = it.get("offers")
                    if isinstance(offers, list) and offers:
                        offers = offers[0]
                    if isinstance(offers, dict):
                        p_val = float(offers.get("price") or 0)
                        if p_val > 0:
                            price = p_val
                        avail = str(offers.get("availability") or "")
                        if "outofstock" in avail.lower():
                            in_stock = False
        except Exception:
            continue

    # Shopify product JSON fallback embedded in page source
    if not upc or price <= 0:
        for raw_code in re.findall(r'"(?:barcode|gtin|upc)"\s*:\s*"(\d{11,14})"', html, re.I):
            nc = normalize_upc(raw_code)
            if nc:
                upc = nc
                break
        if price <= 0:
            m_p = re.search(r'"price"\s*:\s*(\d+)', html)
            if m_p:
                cents = int(m_p.group(1))
                if cents >= 100:
                    price = round(cents / 100.0, 2)

    if not upc:
        for raw_code in re.findall(r"(?:upc|gtin|ean|barcode)[^0-9]{0,25}(\d{11,14})", html, re.I):
            nc = normalize_upc(raw_code)
            if nc:
                upc = nc
                break

    if not upc or price <= 0 or not in_stock:
        return None

    return {
        "url": url,
        "upc": upc,
        "sku": sku,
        "mpn": mpn,
        "title": title,
        "brand": brand,
        "price": price,
    }


def fetch_keepa_by_upcs(upcs: List[str]) -> Dict[str, Dict[str, Any]]:
    """Query Keepa in batches of 50 with history=0 (1 token/UPC) and 429 refill backoff."""
    if not KEEPA_API_KEY or not upcs:
        return {}
    out: Dict[str, Dict[str, Any]] = {}

    for i in range(0, len(upcs), 50):
        batch = upcs[i : i + 50]
        params = {
            "key": KEEPA_API_KEY,
            "domain": 1,
            "code": ",".join(batch),
            "stats": 90,
            "history": 0,
        }
        payload: Optional[Dict[str, Any]] = None

        for attempt in range(1, 10):
            try:
                resp = requests.get("https://api.keepa.com/product", params=params, timeout=35)
                if resp.status_code == 429:
                    wait_sec = 65
                    try:
                        refill_ms = int(resp.json().get("refillIn") or 0)
                        if refill_ms > 0:
                            wait_sec = max(20, int(refill_ms / 1000) + 5)
                    except Exception:
                        pass
                    print(
                        f"[KEEPA-429] Token bucket empty on batch {i // 50 + 1} "
                        f"(attempt {attempt}/9). Waiting {wait_sec}s for refill..."
                    )
                    time.sleep(wait_sec)
                    continue

                resp.raise_for_status()
                payload = resp.json()
                break
            except Exception as exc:
                print(f"[WARN] Keepa lookup failed on batch {i // 50 + 1}: {exc}")
                break

        if not payload:
            continue

        for prod in payload.get("products") or []:
            asin = str(prod.get("asin") or "").strip().upper()
            if not asin:
                continue
            stats = prod.get("stats") or {}
            current = stats.get("current") or []
            avg90 = stats.get("avg90") or []

            bb_cents = (
                current[18]
                if len(current) > 18 and current[18] and current[18] > 0
                else (current[1] if len(current) > 1 and current[1] and current[1] > 0 else 0)
            )
            avg90_cents = avg90[18] if len(avg90) > 18 and avg90[18] and avg90[18] > 0 else bb_cents
            bsr = current[3] if len(current) > 3 and current[3] and current[3] > 0 else 0
            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))

            rec = {
                "asin": asin,
                "title": prod.get("title") or "",
                "brand": prod.get("brand") or "",
                "category": (prod.get("categoryTree") or [{}])[0].get("name", ""),
                "buy_box_price": round(bb_cents / 100.0, 2),
                "avg90_bb": round(avg90_cents / 100.0, 2),
                "sales_rank": int(bsr),
                "competitive_fba": fba,
                "fbm_sellers": fbm,
                "total_sellers": fba + fbm,
                "monthly_velocity": int(prod.get("monthlySold") or 0),
                "drops_90": int(stats.get("salesRankDrops90") or 0),
                "fba_fee": round(((prod.get("fbaFees") or {}).get("pickAndPackFee") or 0) / 100.0, 2),
            }
            for field in ("upcList", "eanList"):
                for c in prod.get(field) or []:
                    nc = normalize_upc(c)
                    if nc:
                        out[nc] = rec

        if (i // 50 + 1) % 5 == 0:
            print(
                f"[KEEPA] Processed {min(i + 50, len(upcs))}/{len(upcs)} UPCs | "
                f"tokensLeft={payload.get('tokensLeft')}"
            )
        time.sleep(1.5)

    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Contarmarket Wholesale Catalog Scraper")
    parser.add_argument("--discount", type=float, default=0.0, help="Account/volume discount rate (default 0.0)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--max-html-fetches", type=int, default=500, help="Max uncached product pages to fetch per run")
    parser.add_argument("--refresh-cache", action="store_true", help="Re-fetch cached product pages for fresh prices")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    cache = load_cache()
    urls = discover_product_urls()

    to_fetch = urls if args.refresh_cache else [u for u in urls if u not in cache]
    to_fetch = to_fetch[: args.max_html_fetches]
    print(f"[INFO] Contarmarket cache size: {len(cache)} | Fetching {len(to_fetch)} product pages...")

    for idx, u in enumerate(to_fetch, 1):
        try:
            resp = requests.get(u, headers=HEADERS, timeout=20)
            if resp.status_code == 200:
                parsed = parse_product_html(u, resp.text)
                if parsed:
                    cache[u] = parsed
                elif u in cache:
                    del cache[u]
            if idx % 100 == 0:
                print(f"[INFO] Fetched {idx}/{len(to_fetch)} HTML pages | Cached valid items: {len(cache)}")
            time.sleep(0.25)
        except Exception:
            continue

    save_cache(cache)

    parsed_items: Dict[str, Dict[str, Any]] = {}
    for res in cache.values():
        upc = normalize_upc(res.get("upc"))
        price = float(res.get("price") or 0)
        if not upc or price <= 0:
            continue
        title = str(res.get("title") or "")
        net_pack = price * (1.0 - args.discount)
        pack_qty = extract_pack_count(title)
        unit_cost = round((net_pack / pack_qty) + args.inbound_per_unit, 4)

        if upc in parsed_items and unit_cost >= parsed_items[upc]["single_unit_cost"]:
            continue

        parsed_items[upc] = {
            "upc": upc,
            "sku": str(res.get("sku") or ""),
            "mpn": str(res.get("mpn") or ""),
            "title": title,
            "brand": str(res.get("brand") or ""),
            "pack_qty": pack_qty,
            "single_unit_cost": unit_cost,
        }

    print(f"[FUNNEL] Contarmarket valid UPCs: {len(parsed_items)}. Querying Keepa...")
    keepa_map = fetch_keepa_by_upcs(list(parsed_items.keys()))
    print(f"[FUNNEL] Keepa ASIN matches: {len(keepa_map)}")

    rejections = {
        "no_keepa_or_low_bb": 0,
        "negative_margin": 0,
        "roi_out_of_bounds": 0,
        "below_500_our_share": 0,
    }
    qualified: List[Dict[str, Any]] = []

    for upc, item in parsed_items.items():
        kp = keepa_map.get(upc)
        if not kp or kp["buy_box_price"] < 12.0:
            rejections["no_keepa_or_low_bb"] += 1
            continue

        amz_title = kp["title"] or item["title"]
        amz_pack = extract_pack_count(amz_title)
        landed_bundle_cogs = round(item["single_unit_cost"] * amz_pack, 2)
        bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
        if landed_bundle_cogs >= bb:
            rejections["negative_margin"] += 1
            continue

        ref_fee = bb * 0.15
        fba_fee = kp["fba_fee"] if kp["fba_fee"] > 0 else max(3.50, bb * 0.18)
        net_profit = round(bb - ref_fee - fba_fee - landed_bundle_cogs, 2)
        if net_profit <= 0:
            rejections["negative_margin"] += 1
            continue

        roi_pct = (net_profit / landed_bundle_cogs) * 100.0
        if roi_pct < 15.0 or roi_pct > 350.0:
            rejections["roi_out_of_bounds"] += 1
            continue

        vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
        our_share = round(vel / (kp["competitive_fba"] + 1), 1)
        our_monthly_profit = round(our_share * net_profit, 2)
        if our_share < 10.0 or our_monthly_profit < 500.0:
            rejections["below_500_our_share"] += 1
            continue

        qualified.append({
            "asin": kp["asin"],
            "title": amz_title,
            "brand": kp["brand"] or item["brand"],
            "category": kp["category"],
            "pack_count": amz_pack,
            "monthly_velocity": vel,
            "competitive_fba": kp["competitive_fba"],
            "fbm_sellers": kp["fbm_sellers"],
            "total_sellers": kp["total_sellers"],
            "sales_rank": kp["sales_rank"],
            "days_to_fba": 6,
            "buy_box_price": bb,
            "avg90_bb": kp["avg90_bb"],
            "wholesale_cost": landed_bundle_cogs,
            "vendor_unit_cost": round(item["single_unit_cost"], 2),
            "vendor": "Contarmarket",
            "notes": (
                f"CONTAR SKU {item['sku']} (MPN {item['mpn']}) | "
                f"${item['single_unit_cost']:.2f}/u x {amz_pack}-pk = ${landed_bundle_cogs:.2f} COGS | "
                f"{roi_pct:.1f}% ROI | ${our_monthly_profit:,.0f}/mo Our Share"
            ),
        })

    print(f"[FUNNEL] Qualified: {len(qualified)} | Rejections: {rejections}")
    if args.dry_run or not qualified:
        return

    for i in range(0, len(qualified), 100):
        chunk = qualified[i : i + 100]
        is_last = (i + 100) >= len(qualified)
        resp = requests.post(
            WEBHOOK_URL,
            json={"action": "APPEND_LEADS", "leads": chunk, "skip_sync": not is_last},
            timeout=60,
        )
        print(f"[POST] Batch {i // 100 + 1}: {resp.text[:200]}")


if __name__ == "__main__":
    main()
