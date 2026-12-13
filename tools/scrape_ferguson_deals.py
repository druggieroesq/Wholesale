#!/usr/bin/env python3
"""
tools/scrape_ferguson_deals.py
------------------------------
Ferguson Reverse-Sourcing Finder via Keepa Product Finder API (Zero ferguson.com Scraping)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Queries Keepa POST /query (11 tokens for 50 ASINs) + GET /product with history=0 (1 token/ASIN)
  and automatic HTTP 429 refill backoff across Ferguson's proprietary/house brands (PROFLO,
  PROSELECT, FNW, Mirabelle, RAPTOR, Durastar) and core plumbing/HVAC lines (Moen, Kohler,
  Delta, Jones Stephens, Watts, Zurn, Sloan, Honeywell Home, BrassCraft, Oatey, RectorSeal,
  Nibco, Apollo Valves, Sioux Chief).
- Fixes duplicate offerCountFBA_lte / current_COUNT_NEW_lte caps, lowers Buy Box floor to $9.50,
  supports multi-page Keepa queries, saves all qualified leads into SQLite `verified_deals`
  (so `sp_api_restrictions_daemon.py` audits gating automatically), and pushes leads to
  Google Sheets under `/tmp/sheet_webhook.lock` with direct Ferguson MPN/UPC search links.
"""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import urllib.parse
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=True)

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv(
            "WEBHOOK_URL",
            "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
        ),
    ),
).strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "ferguson_keepa_seen_asins.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_ferguson.lock")

# Ferguson exclusive/proprietary brands + core plumbing/HVAC trade brands
DEFAULT_FERGUSON_BRANDS = [
    "PROFLO",
    "PROSELECT",
    "FNW",
    "Mirabelle",
    "RAPTOR",
    "Durastar",
    "Moen",
    "Kohler",
    "Delta",
    "Jones Stephens",
    "Watts",
    "Zurn",
    "Sloan",
    "Honeywell Home",
    "BrassCraft",
    "Oatey",
    "RectorSeal",
    "Nibco",
    "Apollo Valves",
    "Sioux Chief",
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
    max_retries: int = 12,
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


def query_keepa_finder(brands: List[str], per_page: int = 500, page: int = 0) -> List[str]:
    if not KEEPA_API_KEY:
        print("[ERROR] KEEPA_API_KEY is not set.")
        return []

    selection = {
        "productType": [0],
        "brand": brands[:50],
        "current_BUY_BOX_SHIPPING_gte": 950,
        "offerCountFBA_lte": 8,
        "current_COUNT_NEW_gte": 1,
        "buyBoxIsAmazon": False,
        "salesRankDrops30_gte": 5,
        "sort": [["salesRankDrops30", "desc"]],
        "perPage": max(50, min(per_page, 500)),
        "page": page,
    }

    try:
        data = keepa_request_with_retry(
            "POST",
            "https://api.keepa.com/query",
            params={"key": KEEPA_API_KEY, "domain": 1},
            json_body=selection,
        )
        asin_list = data.get("asinList") or []
        print(
            f"[KEEPA-FINDER] Matched {data.get('totalResults', len(asin_list))} total ASINs "
            f"(fetched {len(asin_list)} on page {page} | tokensLeft={data.get('tokensLeft')})"
        )
        return [str(a).strip().upper() for a in asin_list if a]
    except Exception as exc:
        print(f"[WARN] Keepa Product Finder query failed: {exc}")
        return []


def fetch_keepa_products(asins: List[str]) -> List[Dict[str, Any]]:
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
            "history": 0,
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


def save_qualified_to_sqlite(qualified: List[Dict[str, Any]]) -> int:
    """Persists qualified Ferguson leads into SQLite `verified_deals` (schema-safe)."""
    if not qualified or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols:
        conn.close()
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    saved = 0
    for item in qualified:
        row_map = {
            "asin": item["asin"],
            "title": item["title"],
            "brand": item["brand"],
            "vendor": "FERGUSON",
            "mpn": item.get("mpn", ""),
            "upc": item.get("upc", ""),
            "wholesale_cost": item["wholesale_cost"],
            "buy_box_price": item["buy_box_price"],
            "net_profit": item["net_profit"],
            "roi_pct": item["roi_pct"],
            "monthly_velocity": item["monthly_velocity"],
            "monthly_profit_pool": item["monthly_profit_pool"],
            "sales_rank": item["sales_rank"],
            "notes": item["notes"],
            "direct_url": item["direct_url"],
            "status": "ACTIVE",
            "created_at": now_iso,
            "updated_at": now_iso,
        }
        use_cols = [c for c in cols if c in row_map]
        cur.execute(
            f"INSERT OR REPLACE INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
            [row_map[c] for c in use_cols],
        )
        saved += 1

    conn.commit()
    conn.close()
    return saved


def main() -> None:
    parser = argparse.ArgumentParser(description="Ferguson Reverse-Sourcing Finder via Keepa Product Finder API")
    parser.add_argument("--brands", type=str, default=",".join(DEFAULT_FERGUSON_BRANDS))
    parser.add_argument("--per-page", type=int, default=500)
    parser.add_argument("--pages", type=int, default=2)
    parser.add_argument("--target-roi", type=float, default=15.0)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--include-seen", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[INFO] Another FergusonFinder run is already active; skipping.")
        lock_fp.close()
        return

    try:
        brands = [b.strip() for b in args.brands.split(",") if b.strip()]
        seen_asins = set() if args.include_seen else load_seen_asins()

        candidate_asins: List[str] = []
        for page in range(max(1, args.pages)):
            page_asins = query_keepa_finder(brands, per_page=args.per_page, page=page)
            if not page_asins:
                break
            candidate_asins.extend(page_asins)
            if len(page_asins) < args.per_page:
                break

        candidate_asins = list(dict.fromkeys(candidate_asins))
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

            bb_cents = next(
                (current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0),
                0,
            )
            avg90_cents = next(
                (avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0),
                bb_cents,
            )
            bsr = current[3] if len(current) > 3 and current[3] and current[3] > 0 else 0

            bb_curr = round(bb_cents / 100.0, 2)
            bb_90 = round(avg90_cents / 100.0, 2)
            bb = min(bb_curr, bb_90) if bb_90 > 0 else bb_curr
            if bb < 9.50:
                continue

            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))
            if not ((fba == 0 and fbm >= 1) or (1 <= fba <= 8)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0)
            if vel <= 0:
                vel = max(1, round((drops_90 / 3.0) * 1.15))

            our_share = round(vel / (fba + 1), 1)
            if our_share < 5.0:
                continue

            ref_pct = 0.08 if bb < 10.0 else 0.15
            ref_fee = round(bb * ref_pct, 2)
            fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            fba_fee = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.25, bb * 0.12)), 2)

            net_payout = round(bb - ref_fee - fba_fee, 2)
            if net_payout <= 0:
                continue

            roi_mult = 1.0 + (args.target_roi / 100.0)
            max_landed_cogs = round(net_payout / roi_mult, 2)
            if max_landed_cogs <= 1.0:
                continue

            min_net_profit = round(net_payout - max_landed_cogs, 2)
            roi_pct = round((min_net_profit / max_landed_cogs) * 100.0, 2)
            monthly_pool = round(vel * min_net_profit, 2)
            our_monthly_profit = round(our_share * min_net_profit, 2)
            if our_monthly_profit < 250.0:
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
            ferguson_search_url = f"https://www.ferguson.com/search?searchTerm={urllib.parse.quote_plus(lookup_term)}"

            seen_asins.add(asin)
            qualified.append({
                "asin": asin,
                "title": title,
                "brand": brand,
                "category": category,
                "pack_count": amz_pack,
                "monthly_velocity": vel,
                "drops_90": drops_90,
                "competitive_fba": fba,
                "fbm_sellers": fbm,
                "total_sellers": fba + fbm,
                "sales_rank": int(bsr),
                "days_to_fba": 6,
                "buy_box_price": bb,
                "avg90_bb": bb_90,
                "wholesale_cost": max_landed_cogs,
                "vendor_unit_cost": max_unit_cost_before_inbound,
                "net_profit": min_net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": "FERGUSON",
                "mpn": mpn,
                "upc": upc,
                "direct_url": ferguson_search_url,
                "notes": (
                    f"TARGET FERGUSON BUY <= ${max_unit_cost_before_inbound:.2f}/u (x{amz_pack}-pk = ${max_landed_cogs:.2f} Max COGS "
                    f"for {args.target_roi:.0f}% ROI | >=${our_monthly_profit:,.0f}/mo Our Share) | "
                    f"UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | Check: {ferguson_search_url}"
                ),
            })

        if not args.dry_run:
            save_seen_asins(seen_asins)

        print(f"[FUNNEL] Qualified Ferguson Keepa-Finder targets (>=$250/mo Our Share): {len(qualified)}")
        if args.dry_run:
            for q in qualified[:10]:
                print(f"  - {q['asin']} | {q['brand']} | BB ${q['buy_box_price']} | {q['notes']}")
            return

        if not qualified:
            return

        saved = save_qualified_to_sqlite(qualified)
        print(f"[SQLITE] Saved {saved} Ferguson leads into verified_deals.")

        sheet_lock = open(WEBHOOK_LOCK, "w")
        try:
            fcntl.flock(sheet_lock, fcntl.LOCK_EX)
            for i in range(0, len(qualified), 100):
                chunk = qualified[i : i + 100]
                is_last = (i + 100) >= len(qualified)
                resp = requests.post(
                    WEBHOOK_URL,
                    json={
                        "action": "APPEND_LEADS",
                        "preserve_formulas": True,
                        "preserve_tab_order": True,
                        "sort_ungated_roi": True,
                        "leads": chunk,
                        "skip_sync": not is_last,
                    },
                    timeout=180,
                )
                print(f"[POST] Batch {i // 100 + 1}: {resp.text[:200]}")
                time.sleep(2.0)
        finally:
            try:
                fcntl.flock(sheet_lock, fcntl.LOCK_UN)
                sheet_lock.close()
            except Exception:
                pass
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
