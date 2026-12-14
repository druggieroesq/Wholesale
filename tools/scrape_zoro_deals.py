#!/usr/bin/env python3
"""
tools/scrape_zoro_deals.py (v3.0 — Keepa MRO Discovery + Catalog/Live Zoro Verification + Safe 40-Row Sync)
-----------------------------------------------------------------------------------------------------------
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Queries Keepa POST /query + GET /product (history=0) with proactive token-bucket pacing across
  Zoro's core MRO/industrial brands (`Zoro Select`, `Dayton`, `Westward`, `Brady`, `Hubbell`, `Loctite`,
  `Rubbermaid Commercial Products`, `Klein Tools`, `CRC`, `Akro-Mils`, `Starrett`, `Milton`, `Legend Valve`).
- Enforces NFD-normalized 2026.12.13 IP blocklist, <=10 lb standard-size ceiling, and >=2 seller guard.
- Cross-checks every Keepa target against indexed `Zoro_Catalog.csv` (and optionally live `ZoroWholesaleSession`
  via `--verify-live` using `ZORO_USER` / `ZORO_PASS`):
  * Unmatched Keepa targets are saved to SQLite `candidate_cache` (`status='UNMAPPED_CANDIDATE'`) so
    `zoro_target_scout.py` can verify contract pricing—never polluting `verified_deals` with fake COGS.
  * Catalog- or live-verified Zoro hits with >=18% ROI are promoted to `verified_deals` (`ACTIVE`) and
    pushed to Google Sheets in safe 40-row batches (`sort_ungated_roi: is_last`) under `/tmp/sheet_webhook.lock`.
"""

import argparse
import fcntl
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ZoroFinder: %(message)s"
)
logger = logging.getLogger("ZoroFinder")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INDEXED_CSV = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed" / "Zoro_Catalog.csv"
SEEN_ASINS_FILE = DATA_DIR / "zoro_keepa_seen_asins.json"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_zoro_deals.lock")

KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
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

DEFAULT_ZORO_BRANDS = [
    "Zoro Select",
    "Dayton",
    "Westward",
    "Brady",
    "Hubbell",
    "Loctite",
    "Rubbermaid Commercial Products",
    "Klein Tools",
    "CRC",
    "Akro-Mils",
    "Starrett",
    "Milton",
    "Legend Valve",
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


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or b in ("ZORO", "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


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
        logger.warning(f"Could not save seen ASINs cache: {exc}")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


def load_zoro_catalog_lookup() -> Dict[str, Tuple[float, str]]:
    lookup: Dict[str, Tuple[float, str]] = {}
    if INDEXED_CSV.exists():
        try:
            df = pd.read_csv(INDEXED_CSV, dtype=str)
            for _, row in df.iterrows():
                u = normalize_upc(row.get("upc") or row.get("upc_raw"))
                m = re.sub(r"[^A-Z0-9]", "", str(row.get("mpn") or row.get("clean_mpn") or "").upper())
                url = str(row.get("direct_url") or row.get("source_url") or "").strip()
                try:
                    c = float(row.get("unit_cost") or row.get("wholesale_cost") or 0)
                except ValueError:
                    c = 0.0
                if c > 0.25:
                    if u:
                        lookup[u] = (c, url)
                    if m:
                        lookup[m] = (c, url)
        except Exception:
            pass
    return lookup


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
            logger.warning(f"Keepa network error ({exc}); retrying in 8s...")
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
            logger.info(f"[KEEPA-429] Token bucket empty ({attempt}/{max_retries}). Waiting {wait_sec}s...")
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()

        tokens_left = data.get("tokensLeft")
        if isinstance(tokens_left, (int, float)) and tokens_left <= 35:
            refill_ms = int(data.get("refillIn") or 45000)
            wait_sec = max(30, min(90, int(refill_ms / 1000) + 8))
            logger.info(f"[KEEPA-THROTTLE] tokensLeft={tokens_left}; pausing {wait_sec}s to let bucket refill...")
            time.sleep(wait_sec)

        return data

    raise RuntimeError("Keepa API rate limit (429) persisted after max retries.")


def query_keepa_finder(brands: List[str], per_page: int = 500, page: int = 0) -> List[str]:
    if not KEEPA_API_KEY:
        logger.error("KEEPA_API_KEY is not set.")
        return []

    selection = {
        "productType": [0],
        "brand": brands[:50],
        "current_BUY_BOX_SHIPPING_gte": 1500,
        "offerCountFBA_lte": 8,
        "current_COUNT_NEW_gte": 2,
        "buyBoxIsAmazon": False,
        "salesRankDrops30_gte": 6,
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
        logger.info(
            f"[KEEPA-FINDER] Matched {data.get('totalResults', len(asin_list))} total ASINs "
            f"(fetched {len(asin_list)} on page {page} | tokensLeft={data.get('tokensLeft')})"
        )
        return [str(a).strip().upper() for a in asin_list if a]
    except Exception as exc:
        logger.warning(f"Keepa Product Finder query failed: {exc}")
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
        logger.info(
            f"[KEEPA-PRODUCT] Hydrated batch {batch_idx}/{total_batches} ({len(asins)} ASINs) | "
            f"tokensLeft={payload.get('tokensLeft')}"
        )
        return products
    except Exception as exc:
        logger.warning(f"Keepa product batch {batch_idx} failed: {exc}")
        return []


def evaluate_and_persist(
    raw_products: List[Dict[str, Any]],
    blocked_brands: Set[str],
    catalog_lookup: Dict[str, Tuple[float, str]],
    target_roi: float,
    inbound_per_unit: float,
    seen_asins: Set[str],
    dry_run: bool = False,
) -> Tuple[int, List[Dict[str, Any]]]:
    verified_promoted: List[Dict[str, Any]] = []
    candidate_rows: List[Dict[str, Any]] = []

    for prod in raw_products:
        asin = str(prod.get("asin") or "").strip().upper()
        if not asin:
            continue

        seen_asins.add(asin)
        brand = str(prod.get("brand") or "").strip()
        if not brand or is_blocked(brand, blocked_brands):
            continue

        pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
        weight_lbs = round(pkg_weight_g / 453.592, 2) if pkg_weight_g else 1.0
        if weight_lbs > 10.0:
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
        if bb < 15.0:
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
        if our_share < 6.0:
            continue

        ref_pct = 0.15
        ref_fee = round(bb * ref_pct, 2)
        fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
        base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
        surcharge_35 = round(base_fba * 0.035, 2)
        fba_fee = round(base_fba + surcharge_35, 2)

        net_payout = round(bb - ref_fee - fba_fee, 2)
        if net_payout <= 0:
            continue

        roi_mult = 1.0 + (target_roi / 100.0)
        max_landed_cogs = round(net_payout / roi_mult, 2)
        if max_landed_cogs <= 1.5:
            continue

        min_net_profit = round(net_payout - max_landed_cogs, 2)
        our_monthly_profit = round(our_share * min_net_profit, 2)
        if our_monthly_profit < 225.0:
            continue

        title = str(prod.get("title") or "").strip()
        amz_pack = extract_pack_count(title)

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
        mpn_clean = re.sub(r"[^A-Z0-9]", "", mpn.upper())
        lookup_term = mpn or upc or title[:45]
        default_zoro_url = f"https://www.zoro.com/search?q={urllib.parse.quote_plus(lookup_term)}"

        matched_entry = catalog_lookup.get(upc) or catalog_lookup.get(mpn_clean)
        real_unit_cost = matched_entry[0] if matched_entry else 0.0
        zoro_url = (matched_entry[1] if (matched_entry and matched_entry[1]) else default_zoro_url)

        base_row = {
            "asin": asin,
            "title": title,
            "brand": norm_brand(brand),
            "pack_count": amz_pack,
            "monthly_velocity": vel,
            "drops_90": drops_90,
            "competitive_fba": fba,
            "total_sellers": total_sellers,
            "sales_rank": int(bsr),
            "buy_box_price": bb,
            "avg90_bb": bb_90,
            "referral_pct": ref_pct,
            "fba_fee": fba_fee,
            "weight_lbs": weight_lbs,
            "mpn": mpn,
            "upc": upc,
            "direct_url": zoro_url,
        }

        if real_unit_cost > 0.25:
            landed = round((real_unit_cost + inbound_per_unit) * amz_pack, 2)
            net_profit = round(net_payout - landed, 2)
            roi_pct = round((net_profit / max(0.01, landed)) * 100.0, 1)
            if net_profit >= 3.0 and roi_pct >= target_roi:
                verified_promoted.append({
                    **base_row,
                    "vendor": "ZORO",
                    "wholesale_cost": landed,
                    "net_profit": net_profit,
                    "roi_pct": roi_pct,
                    "monthly_profit_pool": round(vel * net_profit, 2),
                    "notes": f"Verified Zoro Catalog COGS ${landed:.2f} | ROI {roi_pct:.1f}% | {zoro_url}",
                })
                continue

        candidate_rows.append({
            **base_row,
            "wholesale_cost": max_landed_cogs,
        })

    if not dry_run and os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        vd_cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
        cc_cols = {r[1] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}
        now_iso = datetime.now(timezone.utc).isoformat()

        if vd_cols:
            for item in verified_promoted:
                row_map = {
                    "asin": item["asin"],
                    "title": item["title"],
                    "brand": item["brand"],
                    "vendor": "ZORO",
                    "confidence_tier": "[VERIFIED WHOLESALE]",
                    "mpn": item["mpn"],
                    "upc": item["upc"],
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
            for item in candidate_rows:
                cc_map = {
                    "asin": item["asin"],
                    "title": item["title"],
                    "brand": item["brand"],
                    "upc": item["upc"],
                    "mpn": item["mpn"],
                    "sales_rank": item["sales_rank"],
                    "drops_90": item["drops_90"],
                    "monthly_sold": item["monthly_velocity"],
                    "avg90_bb": item["avg90_bb"],
                    "current_bb": item["buy_box_price"],
                    "referral_pct": item["referral_pct"],
                    "fba_fee": item["fba_fee"],
                    "weight_lbs": item["weight_lbs"],
                    "status": "UNMAPPED_CANDIDATE",
                    "num_sellers": item["total_sellers"],
                    "amazon_pack_qty": item["pack_count"],
                    "wholesale_cost": item["wholesale_cost"],
                    "matched_vendor": "",
                    "last_evaluated": now_iso,
                }
                use_cc = [c for c in cc_cols if c in cc_map]
                cur.execute(
                    f"INSERT OR REPLACE INTO candidate_cache ({','.join(use_cc)}) VALUES ({','.join('?' for _ in use_cc)})",
                    [cc_map[c] for c in use_cc],
                )

        conn.commit()
        conn.close()

    return len(candidate_rows), verified_promoted


def push_to_sheets(verified_leads: List[Dict[str, Any]]) -> None:
    if not verified_leads or not WEBHOOK_URL:
        return
    sheet_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(sheet_lock, fcntl.LOCK_EX)
        for i in range(0, len(verified_leads), 40):
            chunk = verified_leads[i : i + 40]
            is_last = (i + 40) >= len(verified_leads)
            for attempt in range(1, 6):
                try:
                    resp = requests.post(
                        WEBHOOK_URL,
                        json={
                            "action": "APPEND_LEADS",
                            "preserve_formulas": True,
                            "preserve_tab_order": True,
                            "sort_ungated_roi": is_last,
                            "leads": chunk,
                            "skip_sync": not is_last,
                        },
                        timeout=180,
                    )
                    if resp.status_code == 200 and resp.text.strip().startswith("{"):
                        logger.info(f"[POST] Batch {i // 40 + 1}: {resp.text[:160]}")
                        break
                except Exception:
                    pass
                time.sleep(6 * attempt)
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(sheet_lock, fcntl.LOCK_UN)
            sheet_lock.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Zoro Reverse-Sourcing Finder via Keepa Product Finder API v3.0")
    parser.add_argument("--brands", type=str, default=",".join(DEFAULT_ZORO_BRANDS))
    parser.add_argument("--per-page", type=int, default=500)
    parser.add_argument("--pages", type=int, default=2)
    parser.add_argument("--target-roi", type=float, default=18.0)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--include-seen", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verify-live", action="store_true", help="Run tools/zoro_target_scout.py on newly discovered candidates")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ZoroFinder run is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked_brands = load_blocked_brands()
        catalog_lookup = load_zoro_catalog_lookup()
        brands = [b.strip() for b in args.brands.split(",") if b.strip() and not is_blocked(b, blocked_brands)]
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
        logger.info(f"[FUNNEL] Candidate ASINs: {len(candidate_asins)} | New unreviewed ASINs: {len(new_asins)}")

        verified_to_push: List[Dict[str, Any]] = []
        total_queued = 0
        total_batches = (len(new_asins) + 24) // 25

        for idx in range(0, len(new_asins), 25):
            batch = new_asins[idx : idx + 25]
            batch_num = idx // 25 + 1
            raw_products = fetch_keepa_batch(batch, batch_num, total_batches)
            queued_cnt, promoted = evaluate_and_persist(
                raw_products,
                blocked_brands=blocked_brands,
                catalog_lookup=catalog_lookup,
                target_roi=args.target_roi,
                inbound_per_unit=args.inbound_per_unit,
                seen_asins=seen_asins,
                dry_run=args.dry_run,
            )
            total_queued += queued_cnt
            verified_to_push.extend(promoted)

            if not args.dry_run:
                save_seen_asins(seen_asins)

            time.sleep(2.5)

        logger.info(
            f"[FUNNEL] Queued {total_queued} unmapped MRO targets into candidate_cache | "
            f"Catalog-verified Zoro leads: {len(verified_to_push)}"
        )

        if verified_to_push and not args.dry_run:
            push_to_sheets(verified_to_push)

        if args.verify_live and not args.dry_run:
            scout_script = ROOT_DIR / "tools" / "zoro_target_scout.py"
            if scout_script.exists():
                subprocess.run(
                    [sys.executable, str(scout_script), "--max-items", "250", "--sync-sheet"],
                    check=False,
                )
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
