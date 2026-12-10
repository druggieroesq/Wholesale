#!/usr/bin/env python3
"""
Zoro Public Guest-Price Scraper (No Login / No Cookies Required | 5% Guest ROI Floor)
- Scrapes Zoro's public guest prices as a conservative COGS floor; any logged-in account
  or Reseller Program discount becomes pure extra margin at checkout.
- Uses SCRAPE_API_KEY (e.g., Scrape.do free tier) when set so Railway's cloud IP never hits
  Akamai/DataDome 403s, or falls back to direct requests.
- Defaults to --min-roi 5.0 (guest-price buffer) and conservative fetch caps so free-tier
  API credits stretch across all 4 weekly runs per month.
"""

import argparse
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional
import urllib.parse
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SCRAPE_API_KEY = os.getenv("SCRAPE_API_KEY", "").strip()

ZORO_CACHE_FILE = Path("/app/data/zoro_upc_cache.json")
BASE_SITE = "https://www.zoro.com"
TARGET_PATHS = [
    "/deals/",
    "/c/zoro-select/4510/",
    "/c/janitorial-cleaning-supplies/15/",
    "/c/safety-security/18/",
    "/c/plumbing/17/",
    "/c/electrical-lighting/12/",
    "/c/adhesives-sealants-tape/10/",
    "/c/shipping-packaging-office-supplies/20/",
]


def fetch_html(url: str) -> str:
    if SCRAPE_API_KEY:
        encoded = urllib.parse.quote_plus(url)
        api_url = f"http://api.scrape.do/?token={SCRAPE_API_KEY}&url={encoded}&geoCode=us&super=true"
        resp = requests.get(api_url, timeout=60)
        resp.raise_for_status()
        return resp.text

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
    }
    resp = requests.get(url, headers=headers, timeout=25)
    resp.raise_for_status()
    return resp.text


def load_cache() -> Dict[str, Dict[str, Any]]:
    if ZORO_CACHE_FILE.exists():
        try:
            data = json.loads(ZORO_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def save_cache(cache: Dict[str, Dict[str, Any]]) -> None:
    try:
        ZORO_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        ZORO_CACHE_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save Zoro UPC cache: {exc}")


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


def parse_product_html(url: str, html: str) -> Optional[Dict[str, Any]]:
    ld_blocks = re.findall(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', html, re.S | re.I)
    title = brand = sku = mpn = upc = ""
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
                    brand = str(b.get("name") if isinstance(b, dict) else (b or brand)).strip()
                    sku = str(it.get("sku") or sku).strip()
                    mpn = str(it.get("mpn") or mpn).strip()
                    for g_key in ("gtin12", "gtin13", "gtin14", "gtin", "upc"):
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
                        if "outofstock" in str(offers.get("availability") or "").lower():
                            in_stock = False
        except Exception:
            continue

    m_dom_price = re.search(r'data-za="product-price"[^>]*>\s*\$?\s*(\d+(?:,\d{3})*(?:\.\d{2})?)', html, re.I)
    if m_dom_price:
        dom_val = float(m_dom_price.group(1).replace(",", ""))
        if 0 < dom_val < price or price == 0.0:
            price = dom_val

    if not upc:
        for raw_code in re.findall(r"(?:upc|gtin|ean)[^0-9]{0,25}(\d{11,14})", html, re.I):
            nc = normalize_upc(raw_code)
            if nc:
                upc = nc
                break

    if not upc or price <= 0 or not in_stock:
        return None

    return {"url": url, "upc": upc, "sku": sku, "mpn": mpn, "title": title, "brand": brand, "price": price}


def fetch_keepa_by_upcs(upcs: List[str]) -> Dict[str, Dict[str, Any]]:
    if not KEEPA_API_KEY or not upcs:
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(upcs), 50):
        batch = upcs[i : i + 50]
        params = {"key": KEEPA_API_KEY, "domain": 1, "code": ",".join(batch), "stats": 90, "buybox": 1}
        try:
            resp = requests.get("https://api.keepa.com/product", params=params, timeout=30)
            resp.raise_for_status()
            for prod in resp.json().get("products") or []:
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
        except Exception as exc:
            print(f"[WARN] Keepa lookup failed: {exc}")
        time.sleep(0.5)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Zoro Guest-Price Scraper (5% Guest ROI Floor)")
    parser.add_argument("--min-roi", type=float, default=5.0, help="Minimum guest-price ROI %% floor for Zoro (default 5.0)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--max-pages", type=int, default=1, help="Max category pages per category (default 1)")
    parser.add_argument("--max-fetches", type=int, default=20, help="Max new product pages per run (default 20)")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    if not SCRAPE_API_KEY:
        print("[WARN] SCRAPE_API_KEY is not set — direct Railway IP requests may hit Zoro WAF 403.")

    cache = load_cache()
    urls: set[str] = set()

    for path in TARGET_PATHS:
        found = 0
        for pg in range(1, args.max_pages + 1):
            sep = "&" if "?" in path else "?"
            target = f"{BASE_SITE}{path}{sep}page={pg}" if pg > 1 else f"{BASE_SITE}{path}"
            try:
                html = fetch_html(target)
                matches = re.findall(r'href="(/[\w-]+/i/[A-Za-z0-9]+/)"', html)
                before = len(urls)
                for m in matches:
                    urls.add(BASE_SITE + m)
                added = len(urls) - before
                found += added
                if added == 0:
                    break
            except Exception as exc:
                print(f"[WARN] Failed on {path} p.{pg}: {exc}")
                break
        print(f"[INFO] Zoro path '{path}': discovered {found} product URLs")

    # Prioritize uncached URLs first so free API credits index new SKUs every run
    uncached_urls = [u for u in sorted(urls) if u not in cache]
    cached_urls = [u for u in sorted(urls) if u in cache]
    fetch_queue = (uncached_urls + cached_urls)[: args.max_fetches]

    parsed_items: Dict[str, Dict[str, Any]] = {}
    for idx, u in enumerate(fetch_queue, 1):
        try:
            html = fetch_html(u)
            res = parse_product_html(u, html)
            if not res:
                continue
            cache[u] = res
            upc = res["upc"]
            pack_qty = extract_pack_count(res["title"])
            unit_cost = round((res["price"] / pack_qty) + args.inbound_per_unit, 4)
            if upc in parsed_items and unit_cost >= parsed_items[upc]["single_unit_cost"]:
                continue
            parsed_items[upc] = {
                "upc": upc,
                "sku": res["sku"],
                "mpn": res["mpn"],
                "title": res["title"],
                "brand": res["brand"],
                "single_unit_cost": unit_cost,
            }
            if idx % 10 == 0:
                print(f"[INFO] Fetched {idx}/{len(fetch_queue)} pages | Valid UPCs: {len(parsed_items)}")
        except Exception:
            continue

    save_cache(cache)
    print(f"[FUNNEL] Zoro valid UPCs extracted: {len(parsed_items)}. Querying Keepa...")
    keepa_map = fetch_keepa_by_upcs(list(parsed_items.keys()))
    print(f"[FUNNEL] Keepa ASIN matches: {len(keepa_map)}")

    qualified: List[Dict[str, Any]] = []
    for upc, item in parsed_items.items():
        kp = keepa_map.get(upc)
        if not kp or kp["buy_box_price"] < 12.0:
            continue
        amz_title = kp["title"] or item["title"]
        amz_pack = extract_pack_count(amz_title)
        cogs = round(item["single_unit_cost"] * amz_pack, 2)
        bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
        if cogs >= bb:
            continue
        ref_fee = bb * 0.15
        fba_fee = kp["fba_fee"] if kp["fba_fee"] > 0 else max(3.50, bb * 0.18)
        net_profit = round(bb - ref_fee - fba_fee - cogs, 2)
        if net_profit <= 0:
            continue
        roi_pct = (net_profit / cogs) * 100.0
        if roi_pct < args.min_roi or roi_pct > 350.0:
            continue
        vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
        our_share = round(vel / (kp["competitive_fba"] + 1), 1)
        our_monthly_profit = round(our_share * net_profit, 2)
        if our_share < 10.0 or our_monthly_profit < 500.0:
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
            "wholesale_cost": cogs,
            "vendor_unit_cost": round(item["single_unit_cost"], 2),
            "vendor": "Zoro",
            "notes": (
                f"ZORO SKU {item['sku']} (MPN {item['mpn']} | GUEST LIST PRICE — LOG IN FOR EXTRA DISC) | "
                f"${item['single_unit_cost']:.2f}/u x {amz_pack}-pk = ${cogs:.2f} COGS | "
                f"{roi_pct:.1f}% Guest ROI | ${our_monthly_profit:,.0f}/mo Our Share"
            ),
        })

    print(f"[FUNNEL] Qualified Zoro leads (min {args.min_roi:.1f}% guest ROI): {len(qualified)}")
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
