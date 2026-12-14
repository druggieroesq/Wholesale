#!/usr/bin/env python3
"""
tools/scrape_ferguson_deals.py (v2.0)
-------------------------------------
Ferguson Reverse-Sourcing Finder via Keepa Product Finder API (Zero ferguson.com Scraping)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Queries Keepa POST /query + GET /product with history=0 and proactive token-bucket pacing
  across Ferguson's proprietary/house brands (PROFLO, PROSELECT, FNW, Mirabelle, RAPTOR, Durastar)
  and core plumbing/HVAC lines (Moen, Kohler, Delta, Jones Stephens, Watts, Zurn, Sloan,
  Honeywell Home, BrassCraft, Oatey, RectorSeal, Nibco, Apollo Valves, Sioux Chief).
- Enforces NFD-normalized IP blocklist and multi-seller guard (>= 2 total sellers).
- Checkpoints qualified leads into SQLite (`verified_deals` + `candidate_cache`) and updates
  `ferguson_keepa_seen_asins.json` every 50 ASINs so progress is never lost on rate limits.
- Pushes leads to Google Sheets under `/tmp/sheet_webhook.lock` with direct Ferguson search links.
"""

import argparse
import fcntl
import json
import os
import re
import sqlite3
import time
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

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
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_ferguson.lock")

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


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_BLOCKLIST_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_brand(b) for b in raw if isinstance(b, str) and b}
            elif isinstance(raw, dict):
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_brand(entry.get("brand", "")))
        except Exception:
            pass
    return blocked


def load_seen_asins() -> Set[str]:
    if SEEN_ASINS_FILE.exists():
        try:
            data = json.loads(SEEN_ASINS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return set(str(x).upper() for x in data if x)
        except Exception:
            pass
    return set()


def save_seen_asins(seen: Set[str]) -> None:
    try:
        SEEN_ASINS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save seen ASINs cache: {exc}", flush=True)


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
    max_retries: int = 25,
) -> Dict[str, Any]:
    for attempt in range(1, max_retries + 1):
        try:
            if method == "POST":
                resp = requests.post(
                    url,
                    params=params,
                    json=json_body,
                    headers={"Content-Type": "application/json"},
                    timeout=50,
                )
            else:
                resp = requests.get(url, params=params, timeout=40)
        except Exception as exc:
            print(f"[WARN] Keepa network error ({exc}); retrying in 8s...", flush=True)
            time.sleep(8)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                err_data = resp.json()
                refill_ms = int(err_data.get("refillIn") or 0)
                if refill_ms > 0:
                    wait_sec = max(20, int(refill_ms / 1000) + 6)
            except Exception:
                pass
            print(
                f"[KEEPA-429] Token bucket empty (attempt {attempt}/{max_retries}). Waiting {wait_sec}s for refill...",
                flush=True,
            )
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()

        # Proactive token-bucket guard: pause cleanly before dipping negative
        tokens_left = data.get("tokensLeft")
        if isinstance(tokens_left, (int, float)) and tokens_left <= 35:
            refill_ms = int(data.get("refillIn") or 45000)
            wait_sec = max(30, min(90, int(refill_ms / 1000) + 8))
            print(
                f"[KEEPA-THROTTLE] tokensLeft={tokens_left}; pausing {wait_sec}s to let bucket refill...",
                flush=True,
            )
            time.sleep(wait_sec)

        return data

    raise RuntimeError("Keepa API rate limit (429) persisted after max retries.")


def query_keepa_finder(brands: List[str], per_page: int = 500, page: int = 0) -> List[str]:
    if not KEEPA_API_KEY:
        print("[ERROR] KEEPA_API_KEY is not set.", flush=True)
        return []

    selection = {
        "productType": [0],
        "brand": brands[:50],
        "current_BUY_BOX_SHIPPING_gte": 950,
        "offerCountFBA_lte": 8,
        "current_COUNT_NEW_gte": 2,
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
            f"(fetched {len(asin_list)} on page {page} | tokensLeft={data.get('tokensLeft')})",
            flush=True,
        )
        return [str(a).strip().upper() for a in asin_list if a]
    except Exception as exc:
        print(f"[WARN] Keepa Product Finder query failed: {exc}", flush=True)
        return []


def fetch_keepa_batch(asins: List[str], batch_idx: int, total_batches: int) -> List[Dict[str, Any]]:
    if not KEEPA_API_KEY or not asins:
        return []
    params = {
        "key": KEEPA_API_KEY,
        "domain": 1,
        "asin": ",".join(asins),
        "stats": 90,
        "history": 0,
    }
    try:
        payload = keepa_request_with_retry("GET", "https://api.keepa.com/product", params=params)
        products = payload.get("products") or []
        print(
            f"[KEEPA-PRODUCT] Hydrated batch {batch_idx}/{total_batches} ({len(asins)} ASINs) | "
            f"tokensLeft={payload.get('tokensLeft')}",
            flush=True,
        )
        return products
    except Exception as exc:
        print(f"[WARN] Keepa product batch {batch_idx} failed: {exc}", flush=True)
        return []


def save_qualified_to_sqlite(qualified: List[Dict[str, Any]]) -> int:
    if not qualified or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    vd_cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    cc_cols = {r[1] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}
    if not vd_cols:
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
            "confidence_tier": "REVERSE_FINDER_TARGET",
            "mpn": item.get("mpn", ""),
            "upc": item.get("upc", ""),
            "wholesale_cost": item["wholesale_cost"],
            "buy_box_price": item["buy_box_price"],
            "net_profit": item["net_profit"],
            "roi_pct": item["roi_pct"],
            "roi_percent": item["roi_pct"],
            "monthly_velocity": item["monthly_velocity"],
            "monthly_profit_pool": item["monthly_profit_pool"],
            "sales_rank": item["sales_rank"],
            "notes": item["notes"],
            "direct_url": item["direct_url"],
            "status": "ACTIVE",
            "created_at": now_iso,
            "updated_at": now_iso,
        }
        use_cols = [c for c in vd_cols if c in row_map]
        cur.execute(
            f"INSERT OR REPLACE INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
            [row_map[c] for c in use_cols],
        )

        if cc_cols:
            cc_map = {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "upc": item.get("upc", ""),
                "mpn": item.get("mpn", ""),
                "sales_rank": item["sales_rank"],
                "drops_90": item["drops_90"],
                "monthly_sold": item["monthly_velocity"],
                "avg90_bb": item["avg90_bb"],
                "current_bb": item["buy_box_price"],
                "referral_pct": item["referral_pct"],
                "fba_fee": item["fba_fee"],
                "status": "ACTIVE",
                "num_sellers": item["total_sellers"],
                "amazon_pack_qty": item["pack_count"],
                "wholesale_cost": item["wholesale_cost"],
                "matched_vendor": "FERGUSON",
                "last_evaluated": now_iso,
            }
            use_cc = [c for c in cc_cols if c in cc_map]
            cur.execute(
                f"INSERT OR REPLACE INTO candidate_cache ({','.join(use_cc)}) VALUES ({','.join('?' for _ in use_cc)})",
                [cc_map[c] for c in use_cc],
            )
        saved += 1

    conn.commit()
    conn.close()
    return saved


def evaluate_products(
    raw_products: List[Dict[str, Any]],
    blocked_brands: Set[str],
    target_roi: float,
    inbound_per_unit: float,
    seen_asins: Set[str],
) -> List[Dict[str, Any]]:
    qualified: List[Dict[str, Any]] = []

    for prod in raw_products:
        asin = str(prod.get("asin") or "").strip().upper()
        if not asin:
            continue

        seen_asins.add(asin)
        brand = str(prod.get("brand") or "").strip()
        if not brand or norm_brand(brand) in blocked_brands:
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
        total_sellers = max(
            fba + fbm,
            int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
        )
        if total_sellers < 2:
            continue
        if not ((fba == 0 and fbm >= 2) or (1 <= fba <= 8)):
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
        base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
        surcharge_35 = round(base_fba * 0.035, 2)
        sub15_fee = 0.38 if bb < 15.0 else 0.0
        fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

        net_payout = round(bb - ref_fee - fba_fee, 2)
        if net_payout <= 0:
            continue

        roi_mult = 1.0 + (target_roi / 100.0)
        max_landed_cogs = round(net_payout / roi_mult, 2)
        if max_landed_cogs <= 1.0:
            continue

        min_net_profit = round(net_payout - max_landed_cogs, 2)
        roi_pct = round((min_net_profit / max_landed_cogs) * 100.0, 2)
        monthly_pool = round(vel * min_net_profit, 2)
        our_monthly_profit = round(our_share * min_net_profit, 2)
        if our_monthly_profit < 120.0:
            continue

        title = str(prod.get("title") or "").strip()
        category = (prod.get("categoryTree") or [{}])[0].get("name", "")
        amz_pack = extract_pack_count(title)

        max_unit_cost_before_inbound = round(max(0.01, (max_landed_cogs / amz_pack) - inbound_per_unit), 2)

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
            "total_sellers": total_sellers,
            "sales_rank": int(bsr),
            "days_to_fba": 6,
            "buy_box_price": bb,
            "avg90_bb": bb_90,
            "wholesale_cost": max_landed_cogs,
            "vendor_unit_cost": max_unit_cost_before_inbound,
            "net_profit": min_net_profit,
            "roi_pct": roi_pct,
            "monthly_profit_pool": monthly_pool,
            "referral_pct": ref_pct,
            "fba_fee": fba_fee,
            "vendor": "FERGUSON",
            "mpn": mpn,
            "upc": upc,
            "direct_url": ferguson_search_url,
            "notes": (
                f"TARGET FERGUSON BUY <= ${max_unit_cost_before_inbound:.2f}/u (x{amz_pack}-pk = ${max_landed_cogs:.2f} Max COGS "
                f"for {target_roi:.0f}% ROI | >=${our_monthly_profit:,.0f}/mo Our Share) | "
                f"UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | Check: {ferguson_search_url}"
            ),
        })

    return qualified


def push_to_sheets(qualified: List[Dict[str, Any]]) -> None:
    if not qualified:
        return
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
            print(f"[POST] Batch {i // 100 + 1}: {resp.text[:200]}", flush=True)
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(sheet_lock, fcntl.LOCK_UN)
            sheet_lock.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Ferguson Reverse-Sourcing Finder via Keepa Product Finder API")
    parser.add_argument("--brands", type=str, default=",".join(DEFAULT_FERGUSON_BRANDS))
    parser.add_argument("--per-page", type=int, default=500)
    parser.add_argument("--pages", type=int, default=3)
    parser.add_argument("--target-roi", type=float, default=18.0)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--include-seen", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[INFO] Another FergusonFinder run is already active; skipping.", flush=True)
        lock_fp.close()
        return

    try:
        blocked_brands = load_blocked_brands()
        brands = [b.strip() for b in args.brands.split(",") if b.strip() and norm_brand(b) not in blocked_brands]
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
        print(f"[FUNNEL] Candidate ASINs: {len(candidate_asins)} | New unreviewed ASINs: {len(new_asins)}", flush=True)

        if not new_asins:
            return

        all_qualified: List[Dict[str, Any]] = []
        total_batches = (len(new_asins) + 24) // 25

        # Hydrate in 25-ASIN Keepa batches and checkpoint to SQLite + disk every 2 batches (50 ASINs)
        for idx in range(0, len(new_asins), 25):
            batch = new_asins[idx : idx + 25]
            batch_num = idx // 25 + 1
            raw_products = fetch_keepa_batch(batch, batch_num, total_batches)
            batch_qualified = evaluate_products(
                raw_products,
                blocked_brands=blocked_brands,
                target_roi=args.target_roi,
                inbound_per_unit=args.inbound_per_unit,
                seen_asins=seen_asins,
            )
            all_qualified.extend(batch_qualified)

            if not args.dry_run and (batch_num % 2 == 0 or batch_num == total_batches):
                save_seen_asins(seen_asins)
                if batch_qualified:
                    save_qualified_to_sqlite(batch_qualified)
                print(
                    f"[CHECKPOINT] Batch {batch_num}/{total_batches} | "
                    f"Cumulative qualified Ferguson leads: {len(all_qualified)}",
                    flush=True,
                )

            time.sleep(2.5)

        print(f"[FUNNEL] Total Qualified Ferguson Keepa-Finder targets: {len(all_qualified)}", flush=True)
        if args.dry_run:
            for q in all_qualified[:10]:
                print(f"  - {q['asin']} | {q['brand']} | BB ${q['buy_box_price']} | {q['notes']}", flush=True)
            return

        if all_qualified:
            push_to_sheets(all_qualified)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
