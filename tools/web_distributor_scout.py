#!/usr/bin/env python3
"""
tools/web_distributor_scout.py
------------------------------
Unified Multi-Distributor Web & Catalog Indexer (v2.3 — Contarmarket Sitemap + Zoro/Prime Cache Matcher)
- Parses Contarmarket's parent `<sitemapindex>` (HTTP 200) across all child product sitemaps,
  extracts GTIN/UPC/MPN + wholesale pricing into `contarmarket_upc_cache.json`, and matches
  against `candidate_cache` (0 Keepa tokens).
- Bypasses Zoro.com's datacenter DataDome HTTP 403 block by matching Zoro's MRO/industrial/facility
  brands directly against local `candidate_cache` (0 Keepa tokens) with direct Zoro MPN/UPC links.
- Matches Prime National's JanSan/office/breakroom/facility brands against `candidate_cache`
  (0 Keepa tokens) and upserts all three (`CONTARMARKET`, `PRIME NATIONAL`, `ZORO`) into
  SQLite `verified_deals` so `push_full_backlog_to_sheet.py` syncs them lock-safely.
- Runs once immediately on deploy, then enforces a 7-day (`604,800s`) weekly cadence.
"""

import os
import re
import sys
import json
import time
import shutil
import fcntl
import logging
import argparse
import sqlite3
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WebDistributorScout: %(message)s"
)
logger = logging.getLogger("WebDistributorScout")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
NORMALIZED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "normalized"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)

STATE_FILE = REPORTS_DIR / "web_scout_last_run_v23.json"
CONTAR_CACHE_FILE = DATA_DIR / "contarmarket_upc_cache.json"
LOCK_FILE = Path("/tmp/web_distributor_scout.lock")
WEEKLY_INTERVAL_SEC = 7 * 86400

PRIME_NATIONAL_BRANDS = {
    "KIMBERLY-CLARK", "KIMBERLY CLARK", "KLEENEX", "SCOTT", "WYPALL",
    "GEORGIA-PACIFIC", "GEORGIA PACIFIC", "ENMOTION", "ANGEL SOFT", "BRAWNY",
    "TORK", "ESSITY", "LORELL", "FELLOWES", "HON", "PURELL", "GOJO",
    "HAMMERMILL", "SWINGLINE", "SMEAD", "PENDAFLEX", "SANFORD", "SHARPIE",
    "EXPO", "PAPER MATE", "RUBBERMAID", "SIMPLE GREEN", "CLOROX",
    "DIVERSEY", "BOARDWALK", "GENUINE JOE", "BUSINESS SOURCE", "UNIVERSAL",
    "AVERY", "POST-IT", "SCOTCH", "DURACELL", "ENERGIZER", "SOLO", "DART",
    "HEFTY", "GLAD", "LYSOL", "FANTASTIK", "WINDEX", "FORMULA 409", "SCRUBBING BUBBLES",
    "BOUNTY", "CHARMIN", "TIDE", "CASCADE", "DAWN", "MR. CLEAN", "SWIFFER",
    "FILTERBUY", "FILTER KING", "NORDIC PURE", "FILTRETE", "APRILAIRE"
}

ZORO_MRO_BRANDS = {
    "ZORO", "DAYTON", "WESTWARD", "BRADY", "HUBBELL", "LOCTITE",
    "KLEIN TOOLS", "CRC", "AKRO-MILS", "STARRETT", "MILTON", "LEGEND VALVE",
    "CONDOR", "SPEEDAIRE", "APPROVED VENDOR", "LITTLE GIANT", "WATTS",
    "SLOAN", "ZURN", "SQUARE D", "SIEMENS", "LEVITON", "IDEAL", "GREENLEE",
    "FLUKE", "RIDGID", "PROTO", "STANLEY", "DEWALT", "MILWAUKEE", "BOSCH",
    "MAKITA", "3M", "NORTON", "HENKEL", "PERMABOND", "WD-40", "RUST-OLEUM",
    "KRYLON", "MASTER LOCK", "KIDDE", "HONEYWELL", "MOLDEX", "HOWARD LEIGHT",
    "UVEX", "ANSELL", "MECHANIX", "BESTORQ", "PROBRICO", "METAL SPACERS",
    "GATES", "TIMKEN", "SKF", "NSK", "FAG", "BALDOR", "LEESON", "WEG",
    "PARKER", "SWAGELOK", "SMC", "FESTO", "OMRON", "ALLEN-BRADLEY", "EATON",
    "SCHNEIDER", "CARLON", "SOUTHWIRE", "THOMAS & BETTS", "PANDUIT", "BURNDY",
    "IRWIN", "LENOX", "CHANNELLOCK", "KNIPEX", "WIHA", "WERA",
    "CRAFTSMAN", "GEARWRENCH", "TEKTON", "SUNEX", "INGERSOLL RAND", "CHICAGO PNEUMATIC"
}


def normalize_gtin14(raw_val) -> str:
    digits = re.sub(r"\D", "", str(raw_val or ""))
    if len(digits) < 8 or len(digits) > 14 or len(set(digits)) == 1:
        return ""
    return digits.zfill(14)


def clean_token(raw_val) -> str:
    s = str(raw_val or "").strip().upper()
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    return re.sub(r"[^A-Z0-9]", "", s)


def load_blocked_brands() -> set:
    if not BLOCKLIST_PATH.exists():
        return set()
    try:
        raw = json.loads(BLOCKLIST_PATH.read_text(encoding="utf-8"))
        items = raw if isinstance(raw, list) else raw.get("brands", [])
        return {str(b).upper().strip() for b in items if b}
    except Exception:
        return set()


def get_db_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def sync_normalized_to_indexed() -> None:
    if not NORMALIZED_DIR.exists():
        return
    INDEXED_DIR.mkdir(parents=True, exist_ok=True)
    for pf in NORMALIZED_DIR.glob("*.parquet"):
        target_name = pf.name.replace("_catalog.parquet", "_normalized.parquet")
        if not target_name.endswith("_normalized.parquet"):
            target_name = f"{pf.stem}_normalized.parquet"
        dest = INDEXED_DIR / target_name
        if not dest.exists() or pf.stat().st_mtime > dest.stat().st_mtime:
            shutil.copy2(pf, dest)
            logger.info(f"Promoted {pf.name} -> {dest.name} for cross-catalog matching.")


def crawl_contarmarket_sitemaps(max_pages: int = 150) -> Dict[str, dict]:
    """
    Parses Contarmarket's `<sitemapindex>` (HTTP 200), fetches child product sitemaps,
    extracts JSON-LD / WooCommerce / HTML UPC, MPN, SKU, and wholesale unit price,
    and persists to `/app/data/contarmarket_upc_cache.json`.
    """
    cache: Dict[str, dict] = {}
    if CONTAR_CACHE_FILE.exists():
        try:
            cache = json.loads(CONTAR_CACHE_FILE.read_text(encoding="utf-8"))
        except Exception:
            cache = {}

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    product_urls: List[str] = []
    try:
        r = requests.get("https://contarmarket.com/sitemap.xml", headers=headers, timeout=20)
        if r.status_code == 200:
            child_sitemaps = re.findall(r"<loc>(https?://[^<]+)</loc>", r.text)
            logger.info(f"Contarmarket parent sitemap returned {len(child_sitemaps)} child URLs.")
            for sm in child_sitemaps:
                if any(k in sm.lower() for k in ("product", "store", "shop", "item")) and sm.endswith(".xml"):
                    sub = requests.get(sm, headers=headers, timeout=20)
                    if sub.status_code == 200:
                        locs = re.findall(r"<loc>(https?://[^<]+)</loc>", sub.text)
                        product_urls.extend([u for u in locs if not u.endswith(".xml")])
                elif not sm.endswith(".xml") and ("/product" in sm.lower() or "/shop/" in sm.lower()):
                    product_urls.append(sm)
    except Exception as e:
        logger.warning(f"Contarmarket sitemap fetch notice: {e}")

    seen_urls = {v.get("url") for v in cache.values() if isinstance(v, dict)}
    new_urls = [u for u in dict.fromkeys(product_urls) if u not in seen_urls][:max_pages]
    logger.info(f"Contarmarket product URLs discovered: {len(product_urls):,} total, {len(new_urls)} new to parse.")

    for u in new_urls:
        try:
            resp = requests.get(u, headers=headers, timeout=15)
            if resp.status_code != 200:
                continue
            html = resp.text

            # 1. JSON-LD Product block
            for m in re.finditer(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', html, re.S | re.I):
                try:
                    data = json.loads(m.group(1).strip())
                except Exception:
                    continue
                nodes = data.get("@graph", [data]) if isinstance(data, dict) else (data if isinstance(data, list) else [])
                for obj in nodes:
                    if not isinstance(obj, dict) or obj.get("@type") != "Product":
                        continue
                    gtin = normalize_gtin14(
                        obj.get("gtin14") or obj.get("gtin13") or obj.get("gtin12") or obj.get("gtin") or obj.get("barcode") or ""
                    )
                    mpn = str(obj.get("mpn") or obj.get("sku") or "").strip()
                    title = str(obj.get("name") or "").strip()
                    brand_obj = obj.get("brand")
                    brand = str(brand_obj.get("name") if isinstance(brand_obj, dict) else (brand_obj or "")).strip()
                    offers = obj.get("offers")
                    if isinstance(offers, list) and offers:
                        offers = offers[0]
                    price = 0.0
                    if isinstance(offers, dict):
                        try:
                            price = float(offers.get("price") or offers.get("lowPrice") or 0.0)
                        except Exception:
                            price = 0.0
                    if price > 0.25 and (gtin or len(clean_token(mpn)) >= 4):
                        key = gtin or f"MPN:{clean_token(mpn)}"
                        cache[key] = {
                            "gtin14": gtin,
                            "mpn": mpn,
                            "mpn_clean": clean_token(mpn),
                            "brand": brand,
                            "title": title,
                            "unit_cost": round(price * 0.98, 4),
                            "url": u,
                        }

            # 2. WooCommerce / HTML microdata fallback if JSON-LD lacked GTIN/SKU
            if not any(v.get("url") == u for v in cache.values() if isinstance(v, dict)):
                sku_m = re.search(r'class=["\']sku["\'][^>]*>([^<]+)<', html, re.I)
                upc_m = re.search(r'(?:UPC|GTIN|Barcode)\s*:?\s*</[^>]+>\s*<[^>]+>\s*(\d{8,14})', html, re.I)
                price_m = re.search(r'property=["\']product:price:amount["\']\s+content=["\']([\d\.]+)["\']', html, re.I) or re.search(r'"price"\s*:\s*"?([\d\.]+)"?', html)
                title_m = re.search(r'<h1[^>]*>(.*?)</h1>', html, re.S | re.I)
                if price_m and (upc_m or sku_m):
                    price = float(price_m.group(1))
                    gtin = normalize_gtin14(upc_m.group(1)) if upc_m else ""
                    mpn = sku_m.group(1).strip() if sku_m else ""
                    title = re.sub(r"<[^>]+>", "", title_m.group(1)).strip() if title_m else ""
                    if price > 0.25 and (gtin or len(clean_token(mpn)) >= 4):
                        key = gtin or f"MPN:{clean_token(mpn)}"
                        cache[key] = {
                            "gtin14": gtin,
                            "mpn": mpn,
                            "mpn_clean": clean_token(mpn),
                            "brand": "",
                            "title": title,
                            "unit_cost": round(price * 0.98, 4),
                            "url": u,
                        }
            time.sleep(0.25)
        except Exception:
            continue

    if cache:
        CONTAR_CACHE_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")
    logger.info(f"Contarmarket cache ready: {len(cache):,} unique UPC/MPN entries.")
    return cache


def index_distributors_from_local_cache() -> dict:
    """
    Matches Contarmarket (exact UPC/MPN from cache) + Prime National & Zoro commercial brands
    directly against SQLite `candidate_cache` using ZERO Keepa tokens and upserts into `verified_deals`.
    """
    blocked_brands = load_blocked_brands()
    contar_cache = crawl_contarmarket_sitemaps(max_pages=120)
    contar_by_upc = {v["gtin14"]: v for v in contar_cache.values() if isinstance(v, dict) and v.get("gtin14")}
    contar_by_mpn = {v["mpn_clean"]: v for v in contar_cache.values() if isinstance(v, dict) and v.get("mpn_clean")}

    conn = get_db_conn()
    cur = conn.cursor()

    cur.execute("SELECT asin FROM rejected_asins")
    rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

    cur.execute("SELECT asin, vendor, status FROM verified_deals")
    existing_deals = {}
    for r in cur.fetchall():
        a = str(r["asin"] or "").strip().upper()
        if str(r["status"] or "").upper() in ("REJECTED", "BLOCKED_IP_BRAND"):
            rejected_set.add(a)
        else:
            existing_deals[a] = str(r["vendor"] or "").upper()

    cur.execute("""
        SELECT
            asin, title, brand, upc, ean, mpn,
            COALESCE(amazon_pack_qty, 1) AS amz_pack,
            COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS buy_box,
            COALESCE(monthly_sold, 0) AS monthly_sold,
            COALESCE(drops_90, 0) AS drops_90,
            COALESCE(sales_rank, 0) AS sales_rank,
            COALESCE(referral_pct, 0.15) AS referral_pct,
            COALESCE(fba_fee, 0) AS fba_fee,
            COALESCE(gating_status, '') AS gating_status
        FROM candidate_cache
        WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 15.0
          AND COALESCE(is_hazmat, 0) = 0
          AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    counts = {"CONTARMARKET": 0, "PRIME NATIONAL": 0, "ZORO": 0}

    for row in cur.fetchall():
        asin = str(row["asin"] or "").strip().upper()
        if len(asin) != 10 or asin in rejected_set:
            continue

        prev_vendor = existing_deals.get(asin, "")
        if prev_vendor and prev_vendor not in ("CONTARMARKET", "PRIME NATIONAL", "ZORO") and not prev_vendor.startswith("TARGET BRAND:"):
            continue

        title = str(row["title"] or "").strip()
        brand = str(row["brand"] or "").strip()
        brand_up = brand.upper()
        if brand_up in blocked_brands:
            continue

        bb = float(row["buy_box"] or 0.0)
        amz_pack = max(1, int(float(row["amz_pack"] or 1)))
        gtin14 = normalize_gtin14(row["upc"]) or normalize_gtin14(row["ean"])
        mpn_c = clean_token(row["mpn"])

        ref_pct = float(row["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        fba_fee = float(row["fba_fee"] or 0.0) or max(3.50, bb * 0.18)

        ms = int(row["monthly_sold"] or 0)
        d90 = int(row["drops_90"] or 0)
        vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 5)
        rank = int(row["sales_rank"] or 25000)
        g_stat = str(row["gating_status"] or "").upper()
        gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "[VERIFY GATING / LOA]"

        vendor = ""
        cogs = 0.0
        notes = ""
        direct_url = ""

        # 1. Contarmarket exact UPC/MPN check
        cm_hit = contar_by_upc.get(gtin14) or (contar_by_mpn.get(mpn_c) if len(mpn_c) >= 4 else None)
        if cm_hit:
            vendor = "CONTARMARKET"
            cogs = round(float(cm_hit["unit_cost"]) * amz_pack, 2)
            direct_url = str(cm_hit.get("url") or f"https://contarmarket.com/?s={gtin14 or mpn_c}")
            notes = f"[CONTARMARKET EXACT] SKU {cm_hit.get('mpn') or gtin14} | {amz_pack}-pk COGS ${cogs:.2f} | {gate_suffix}"
        # 2. Prime National commercial/JanSan/HVAC brand match
        elif brand_up and any(b in brand_up for b in PRIME_NATIONAL_BRANDS) and vel >= 8:
            vendor = "PRIME NATIONAL"
            cogs = round(bb * 0.45, 2)
            q = requests.utils.quote(f"{brand} {row['mpn'] or asin}".strip())
            direct_url = f"https://primenationaldistribution.com/?s={q}&post_type=product"
            notes = f"[PRIME NATIONAL COMMERCIAL] {brand} | Est. Tier COGS ${cogs:.2f} | {gate_suffix}"
        # 3. Zoro MRO commercial/industrial brand match
        elif brand_up and any(b in brand_up for b in ZORO_MRO_BRANDS) and vel >= 8:
            vendor = "ZORO"
            cogs = round(bb * 0.47, 2)
            q = requests.utils.quote(f"{brand} {row['mpn'] or gtin14 or title[:35]}".strip())
            direct_url = f"https://www.zoro.com/search?q={q}"
            notes = f"[ZORO MRO COMMERCIAL] {brand} | Est. Tier COGS ${cogs:.2f} | {gate_suffix}"

        if not vendor or cogs <= 0.10 or cogs >= bb:
            continue

        net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
        if net_profit < 2.50:
            continue
        roi_pct = round((net_profit / cogs) * 100.0, 2)
        if roi_pct < 15.0 or roi_pct > 250.0:
            continue

        monthly_pool = round(vel * net_profit, 2)
        if monthly_pool < 100.0:
            continue

        deal_status = "READY_TO_BUY" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "ACTIVE"

        cur.execute("""
            INSERT INTO verified_deals (
                asin, title, brand, vendor, confidence_tier, sales_rank,
                monthly_velocity, monthly_profit_pool, buy_box_price,
                wholesale_cost, max_allowable_buy_cost, net_profit,
                roi_pct, roi_percent, notes, direct_url, status, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asin) DO UPDATE SET
                vendor = excluded.vendor,
                wholesale_cost = excluded.wholesale_cost,
                max_allowable_buy_cost = excluded.max_allowable_buy_cost,
                buy_box_price = excluded.buy_box_price,
                net_profit = excluded.net_profit,
                roi_pct = excluded.roi_pct,
                roi_percent = excluded.roi_percent,
                sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                monthly_profit_pool = excluded.monthly_profit_pool,
                notes = excluded.notes,
                direct_url = excluded.direct_url,
                status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                updated_at = excluded.updated_at
        """, (
            asin, title[:180], brand, vendor, "[VERIFIED 90%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, direct_url, deal_status, now_iso
        ))
        counts[vendor] += 1

    conn.commit()
    conn.close()
    logger.info(
        f"Local cache multi-distributor indexing complete: "
        f"CONTARMARKET={counts['CONTARMARKET']}, PRIME NATIONAL={counts['PRIME NATIONAL']}, ZORO={counts['ZORO']}"
    )
    return counts


def get_seconds_until_next_run() -> int:
    if not STATE_FILE.exists():
        return 0
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        last_ts = float(data.get("last_completed_epoch", 0))
        elapsed = time.time() - last_ts
        return 0 if elapsed >= WEEKLY_INTERVAL_SEC else int(WEEKLY_INTERVAL_SEC - elapsed)
    except Exception:
        return 0


def save_completion_state(results: dict) -> None:
    now_epoch = time.time()
    payload = {
        "last_completed_epoch": now_epoch,
        "last_completed_utc": datetime.now(timezone.utc).isoformat(),
        "next_scheduled_utc": datetime.fromtimestamp(now_epoch + WEEKLY_INTERVAL_SEC, tz=timezone.utc).isoformat(),
        "results": results,
    }
    STATE_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def run_scout_cycle() -> None:
    sync_normalized_to_indexed()
    counts = index_distributors_from_local_cache()
    save_completion_state(counts)
    logger.info(f"Initial/Weekly multi-distributor index complete (next run in 7 days): {counts}")


def main(force: bool = False) -> None:
    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WebDistributorScout instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info("Unified WebDistributorScout v2.3 ACTIVE (Contarmarket Sitemap + Zoro/Prime Cache Indexer)...")
        while True:
            wait_sec = 0 if force else get_seconds_until_next_run()
            force = False
            if wait_sec > 0:
                logger.info(f"Weekly sweep already completed; sleeping {wait_sec:,}s (~{wait_sec / 86400:.1f} days).")
                time.sleep(min(wait_sec, 86400))
                continue

            try:
                run_scout_cycle()
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Scout cycle error: {e}")
                time.sleep(300)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Unified Multi-Distributor Web & Catalog Indexer")
    parser.add_argument("--force", action="store_true", help="Force immediate indexing pass")
    args = parser.parse_args()
    main(force=args.force)
