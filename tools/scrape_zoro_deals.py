#!/usr/bin/env python3
"""
Zoro Reverse-Sourcing Finder via Keepa Product Finder API (Zero zoro.com Scraping)
- Filename kept as tools/scrape_zoro_deals.py so tools/weekly_catalog_refresh.py
  auto-discovers and runs it every 7 days without hitting zoro.com's WAF.
- Includes automatic Keepa 429 rate-limit backoff (waits for token refill and retries)
  and uses perPage=50 by default (~11 tokens per finder query).
- Calculates exact FBA fees, Our-Share monthly velocity ($500+/mo profit gate), and the
  Maximum Target Zoro Unit Cost needed to achieve your target ROI, then pushes leads to
  Google Sheets with direct Zoro MPN/UPC search links.
"""

import argparse
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List
import urllib.parse
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = Path("/app/data/zoro_keepa_seen_asins.json")

DEFAULT_ZORO_BRANDS = [
    "Zoro Select",
    "Dayton",
    "Westward",
    "3M",
    "Brady",
    "Hubbell",
    "Loctite",
    "Rubbermaid Commercial Products",
    "Honeywell",
    "Klein Tools",
    "RIDGID",
    "CRC",
]


def load_seen_asins() -> set[str]:
    if SEEN_ASINS_FILE.exists():
        try:
            data = json.loads(SEEN_ASINS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return set(str(x).upper() for x in data)
        except Exception:
            pass
    return set()


def save_seen_asins(seen: set[str]) -> None:
    try:
        SEEN_ASINS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save seen ASINs cache: {exc}")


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


def keepa_request_with_retry(
    method: str,
    url: str,
    params: Dict[str, Any],
    json_body: Optional[Dict[str, Any]] = None,
    max_retries: int = 4,
) -> Dict[str, Any]:
    """Execute a Keepa API call, sleeping and retrying automatically on HTTP 429."""
    for attempt in range(1, max_retries + 1):
        if method == "POST":
            resp = requests.post(
                url,
                params=params,
                json=json_body,
                headers={"Content-Type": "application/json"},
                timeout=45,
            )
        else:
            resp = requests.get(url, params=params, timeout=35)

        if resp.status_code == 429:
            wait_sec = 65
            try:
                err_data = resp.json()
                refill_ms = int(err_data.get("refillIn") or 0)
                if refill_ms > 0:
                    wait_sec = max(15, int(refill_ms / 1000) + 5)
            except Exception:
                pass
            print(f"[KEEPA-429] Token bucket empty (attempt {attempt}/{max_retries}). Waiting {wait_sec}s for refill...")
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        return resp.json()

    raise RuntimeError("Keepa API rate limit (429) persisted after max retries.")


def query_keepa_finder(brands: List[str], per_page: int = 50) -> List[str]:
    """Use Keepa Product Finder (POST /query) to find active, multi-seller ASINs for Zoro brands."""
    if not KEEPA_API_KEY:
        print("[ERROR] KEEPA_API_KEY is not set.")
        return []

    url = "https://api.keepa.com/query"
    params = {"key": KEEPA_API_KEY, "domain": 1}

    selection = {
        "productType": [0],
        "brand": brands[:50],
        "current_BUY_BOX_SHIPPING_gte": 1500,
        "offerCountFBA_gte": 2,
        "monthlySold_gte": 30,
        "sort": [["monthlySold", "desc"]],
        "perPage": max(50, min(per_page, 500)),
        "page": 0,
    }

    try:
        data = keepa_request_with_retry("POST", url, params=params, json_body=selection)
        asin_list = data.get("asinList") or []
        tokens_left = data.get("tokensLeft")
        print(
            f"[KEEPA-FINDER] Matched {data.get('totalResults', len(asin_list))} total ASINs "
            f"(fetched top {len(asin_list)} | tokensLeft={tokens_left})"
        )
        return [str(a).strip().upper() for a in asin_list if a]
    except Exception as exc:
        print(f"[WARN] Keepa Product Finder query failed: {exc}")
        return []


def fetch_keepa_products(asins: List[str]) -> List[Dict[str, Any]]:
    """Hydrate candidate ASINs in batches of 25 with 90-day stats & Buy Box data."""
    if not KEEPA_API_KEY or not asins:
        return []
    products: List[Dict[str, Any]] = []
    for i in range(0, len(asins), 25):
        batch = asins[i : i + 25]
        params = {
            "key": KEEPA_API_KEY,
            "domain": 1,
            "asin": ",".join(batch),
            "stats": 90,
            "buybox": 1,
        }
        try:
            payload = keepa_request_with_retry("GET", "https://api.keepa.com/product", params=params)
            products.extend(payload.get("products") or [])
            print(
                f"[KEEPA-PRODUCT] Hydrated batch {i // 25 + 1} ({len(batch)} ASINs) | "
                f"tokensLeft={payload.get('tokensLeft')}"
            )
        except Exception as exc:
            print(f"[WARN] Keepa product batch failed: {exc}")
        time.sleep(2.0)
    return products


def main() -> None:
    parser = argparse.ArgumentParser(description="Zoro Reverse-Sourcing Finder via Keepa Product Finder API")
    parser.add_argument(
        "--brands",
        type=str,
        default=",".join(DEFAULT_ZORO_BRANDS),
        help="Comma-separated Zoro brands to search in Keepa",
    )
    parser.add_argument("--per-page", type=int, default=50, help="Max ASINs to pull from Keepa Finder (default 50)")
    parser.add_argument(
        "--target-roi",
        type=float,
        default=15.0,
        help="Target ROI %% used to compute Max Zoro COGS (default 15.0)",
    )
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound prep/shipping per unit ($)")
    parser.add_argument("--include-seen", action="store_true", help="Re-evaluate ASINs already sent in prior runs")
    parser.add_argument("--dry-run", action="store_true", help="Print results without posting to Google Sheets")
    args = parser.parse_args()

    brands = [b.strip() for b in args.brands.split(",") if b.strip()]
    seen_asins = set() if args.include_seen else load_seen_asins()

    candidate_asins = query_keepa_finder(brands, per_page=args.per_page)
    new_asins = [a for a in candidate_asins if a not in seen_asins]
    print(f"[FUNNEL] Candidate ASINs: {len(candidate_asins)} | New unreviewed ASINs: {len(new_asins)}")

    if not new_asins:
        return

    raw_products = fetch_keepa_products(new_asins)
    qualified: List[Dict[str, Any]] = []

    for prod in raw_products:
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

        bb_curr = round(bb_cents / 100.0, 2)
        bb_90 = round(avg90_cents / 100.0, 2)
        bb = min(bb_curr, bb_90) if bb_90 > 0 else bb_curr
        if bb < 15.0:
            continue

        fba = max(0, int(stats.get("offerCountFBA") or 0))
        fbm = max(0, int(stats.get("offerCountFBM") or 0))
        if fba < 2:
            continue

        drops_90 = int(stats.get("salesRankDrops90") or 0)
        vel = int(prod.get("monthlySold") or 0)
        if vel <= 0:
            vel = max(1, round((drops_90 / 3.0) * 1.15))

        our_share = round(vel / (fba + 1), 1)
        if our_share < 10.0:
            continue

        ref_fee = round(bb * 0.15, 2)
        fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
        fba_fee = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(max(3.50, bb * 0.18), 2)

        net_payout = round(bb - ref_fee - fba_fee, 2)
        if net_payout <= 0:
            continue

        roi_mult = 1.0 + (args.target_roi / 100.0)
        max_landed_cogs = round(net_payout / roi_mult, 2)
        if max_landed_cogs <= 1.0:
            continue

        min_net_profit = round(net_payout - max_landed_cogs, 2)
        our_monthly_profit = round(our_share * min_net_profit, 2)
        if our_monthly_profit < 500.0:
            continue

        title = str(prod.get("title") or "").strip()
        brand = str(prod.get("brand") or "").strip()
        category = (prod.get("categoryTree") or [{}])[0].get("name", "")
        amz_pack = extract_pack_count(title)

        max_unit_cost_before_inbound = round(max(0.01, (max_landed_cogs / amz_pack) - args.inbound_per_unit), 2)

        upc = ""
        for field in ("upcList", "eanList"):
            for c in prod.get(field) or []:
                nc = normalize_upc(c)
                if nc:
                    upc = nc
                    break
            if upc:
                break

        mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
        lookup_term = mpn or upc or title[:45]
        zoro_search_url = f"https://www.zoro.com/s/?q={urllib.parse.quote_plus(lookup_term)}"

        seen_asins.add(asin)
        qualified.append({
            "asin": asin,
            "title": title,
            "brand": brand,
            "category": category,
            "pack_count": amz_pack,
            "monthly_velocity": vel,
            "competitive_fba": fba,
            "fbm_sellers": fbm,
            "total_sellers": fba + fbm,
            "sales_rank": int(bsr),
            "days_to_fba": 6,
            "buy_box_price": bb,
            "avg90_bb": bb_90,
            "wholesale_cost": max_landed_cogs,
            "vendor_unit_cost": max_unit_cost_before_inbound,
            "vendor": "Zoro (Keepa Finder)",
            "notes": (
                f"TARGET ZORO BUY <= ${max_unit_cost_before_inbound:.2f}/u (x{amz_pack}-pk = ${max_landed_cogs:.2f} Max COGS "
                f"for {args.target_roi:.0f}% ROI | >=${our_monthly_profit:,.0f}/mo Our Share) | "
                f"UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | Check: {zoro_search_url}"
            ),
        })

    if not args.dry_run:
        save_seen_asins(seen_asins)

    print(f"[FUNNEL] Qualified Zoro Keepa-Finder targets (>=$500/mo Our Share): {len(qualified)}")
    if args.dry_run:
        for q in qualified[:10]:
            print(f"  - {q['asin']} | {q['brand']} | BB ${q['buy_box_price']} | {q['notes']}")
        return

    if not qualified:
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
