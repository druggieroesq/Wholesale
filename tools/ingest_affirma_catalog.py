#!/usr/bin/env python3
"""
tools/ingest_affirma_catalog.py (v3.8 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Gate)
-----------------------------------------------------------------------------------------------------
Upgrades in v3.8:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`,
  `push_full_backlog_to_sheet.py`, and `multipack_reverse_upc_hunter.py` behind explicit
  `--run-pipeline` flag (prevents Keepa token contention).
- Fixes `is_brand_restricted()` to use exact brand or word-boundary match instead of raw substring.
- Guards Parquet merge against legacy rows missing `mpn_clean` / `upc` columns.
- Preserves v3.7 resilient multi-endpoint Google Sheets CSV fetch + local fallback,
  volume discount tiers + $1.00/unit FBA prep fee, `order_method`, and 15% COGS guard.
"""

import argparse
import csv
import fcntl
import html
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "AFFIRMA"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_CSV = INCOMING_DIR / "Affirma_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Affirma_Catalog.csv"
NORM_CSV = INDEXED_DIR / "affirma_normalized.csv"
NORM_PQ = INDEXED_DIR / "affirma_normalized.parquet"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"
INGEST_LOCK = Path("/tmp/ingest_affirma.lock")

AFFIRMA_SHEET_ID = os.getenv("AFFIRMA_SHEET_ID", "1S8apOisvpG0Zl05iqH54uYIBskSQoUF9qdUb_tXje7U").strip()
AFFIRMA_GID = os.getenv("AFFIRMA_GID", "0").strip()

AFFIRMA_EXPORT_URLS: List[str] = [
    f"https://docs.google.com/spreadsheets/d/{AFFIRMA_SHEET_ID}/export?format=csv&gid={AFFIRMA_GID}",
    f"https://docs.google.com/spreadsheets/d/{AFFIRMA_SHEET_ID}/export?format=csv",
    f"https://docs.google.com/spreadsheets/d/{AFFIRMA_SHEET_ID}/gviz/tq?tqx=out:csv",
]

FETCH_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,text/plain;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

PRESERVED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
    "MANUAL_REVIEW",
    "DISMISSED",
)

AFFIRMA_FBA_FEE_PER_UNIT = 1.00

VOLUME_TIERS: List[Tuple[float, float]] = [
    (20000.0, 0.09),
    (15000.0, 0.07),
    (10000.0, 0.05),
    (5000.0, 0.04),
    (3000.0, 0.03),
]

KNOWN_BRANDS = [
    "Toyota", "Genuine Toyota", "Honda", "Honda Genuine", "AISIN", "GM Genuine Parts",
    "ACDelco", "Mopar", "Motorcraft", "Ford", "Nissan", "Subaru", "BMW", "Bosch",
    "Denso", "NGK", "Bilstein", "KYB", "Moog", "Timken", "Gates", "Dayco",
    "TAMASHII NATIONS", "Bandai Spirits", "Bandai", "Hasbro", "Transformers",
    "NECA", "McFarlane Toys", "Mattel", "LEGO", "Funko", "Hot Wheels",
    "Graco", "DeWalt", "Milwaukee", "Makita", "Klein Tools",
    "Molten", "Golf Pride", "Titleist", "Callaway", "Wilson", "Spalding",
]

ASIN_RE = re.compile(r"/(?:dp|gp/product)/([A-Z0-9]{10})(?:[/?#]|$)", re.I)
MPN_CANDIDATE_RE = re.compile(r"\b([A-Z0-9]{2,6}[-]?[A-Z0-9]{3,10})\b")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] AffirmaIngest: %(message)s",
)
logger = logging.getLogger("AffirmaIngest")


def fetch_affirma_csv() -> str:
    """Fetches Affirma CSV with multi-endpoint Google Sheets fallback + local CSV cache fallback."""
    session = requests.Session()
    session.headers.update(FETCH_HEADERS)

    for url in AFFIRMA_EXPORT_URLS:
        try:
            resp = session.get(url, timeout=45, allow_redirects=True)
            if resp.status_code == 200 and resp.content:
                text = resp.content.decode("utf-8-sig", errors="replace")
                if "<!DOCTYPE html" in text[:200] or "<html" in text[:200].lower():
                    logger.warning(f"Received HTML login/error page instead of CSV from {url}; trying next endpoint...")
                    continue
                if "sku" in text[:1500].lower() and ("wholesale" in text[:1500].lower() or "price" in text[:1500].lower()):
                    logger.info(f"Successfully downloaded Affirma CSV ({len(text):,} bytes) from {url}")
                    return text
                logger.warning(f"CSV from {url} did not contain expected headers; trying next endpoint...")
            else:
                logger.warning(f"HTTP {resp.status_code} from {url}; trying next endpoint...")
        except Exception as exc:
            logger.warning(f"Fetch error on {url}: {exc}; trying next endpoint...")

    for fallback_path in (OUTPUT_CSV, INDEXED_CSV, NORM_CSV):
        if fallback_path.exists() and fallback_path.stat().st_size > 100:
            logger.warning(f"All remote Google Sheets endpoints failed; using local cached CSV: {fallback_path}")
            return fallback_path.read_text(encoding="utf-8-sig", errors="replace")

    raise RuntimeError(
        "Failed to fetch Affirma Distributors Stock Sheet from all Google Sheets endpoints "
        "and no local cached CSV was found."
    )


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and collapse extra whitespace."""
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def norm_upper(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def clean_alnum(text: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", norm_upper(text))


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (PRIMARY_IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_upper(b) for b in raw if isinstance(b, str) and b}
            elif isinstance(raw, dict):
                blocked |= {norm_upper(b) for b in raw.get("permanent_blocks", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(norm_upper(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_upper(entry.get("brand", "")))
        except Exception as exc:
            logger.warning(f"Failed loading IP blocklist: {exc}")
    return blocked


def is_brand_restricted(brand: str, blocked_brands: Set[str]) -> bool:
    """v3.8: Exact brand or word-boundary match on normalized brand only."""
    b = norm_upper(brand)
    if not b or len(b) < 2:
        return False
    if b in blocked_brands:
        return True
    return any(
        len(restricted) >= 4 and (b == restricted or re.search(rf"\b{re.escape(restricted)}\b", b))
        for restricted in blocked_brands
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """v3.8: Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols or not row.get("asin"):
        return 0
    row["updated_at"] = datetime.now(timezone.utc).isoformat()
    use_cols = [c for c in row if c in cols]
    if "asin" not in use_cols:
        return 0
    sets = ",".join(f"{c}=excluded.{c}" for c in use_cols if c != "asin")
    preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_STATUSES)
    cur = conn.execute(
        f"INSERT INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)}) "
        f"ON CONFLICT(asin) DO UPDATE SET {sets} "
        f"WHERE verified_deals.status NOT IN ({preserved_sql}) "
        f"AND UPPER(COALESCE(verified_deals.notes, '')) NOT LIKE '%FINALIZED%'",
        [row[c] for c in use_cols],
    )
    return cur.rowcount


def infer_brand(title: str) -> str:
    t_low = title.lower()
    for candidate in KNOWN_BRANDS:
        if candidate.lower() in t_low:
            return candidate
    first = title.split()[0].strip(",-:") if title.split() else ""
    return first if len(first) >= 2 else "Affirma"


def extract_mpn(title: str, fallback_sku: str) -> str:
    for m in MPN_CANDIDATE_RE.finditer(title.upper()):
        token = m.group(1)
        has_digit = any(c.isdigit() for c in token)
        has_alpha = any(c.isalpha() for c in token)
        if has_digit and (has_alpha or "-" in token) and len(clean_alnum(token)) >= 5:
            return clean_alnum(token)
    return clean_alnum(fallback_sku)


def parse_price(raw: str) -> float:
    cleaned = re.sub(r"[^0-9.]", "", str(raw or ""))
    try:
        return round(float(cleaned), 4) if cleaned else 0.0
    except ValueError:
        return 0.0


def compute_landed_unit_cost(base_unit_cost: float, moq: int) -> Tuple[float, float, str]:
    order_subtotal = round(base_unit_cost * max(moq, 1), 2)
    applied_rate = 0.0
    for min_spend, rate in VOLUME_TIERS:
        if order_subtotal >= min_spend:
            applied_rate = rate
            break
    discounted_product = base_unit_cost * (1.0 - applied_rate)
    landed_unit = round(discounted_product + AFFIRMA_FBA_FEE_PER_UNIT, 4)
    label = f"{int(applied_rate * 100)}%" if applied_rate > 0 else "0%"
    return landed_unit, order_subtotal, label


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS catalog_ingest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vendor TEXT NOT NULL,
            gtin14 TEXT NOT NULL,
            raw_upc TEXT,
            mpn TEXT,
            title TEXT,
            wholesale_cost REAL DEFAULT 0,
            pack_qty INTEGER DEFAULT 1,
            direct_url TEXT,
            asin TEXT DEFAULT '',
            spapi_checked INTEGER DEFAULT 0,
            keepa_checked INTEGER DEFAULT 0,
            created_at TEXT,
            updated_at TEXT,
            UNIQUE(vendor, gtin14)
        )
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    backfilled_asins = 0
    backfilled_upcs = 0
    for r in records:
        raw_upc = normalize_upc(r.get("upc_raw"))
        mpn = str(r.get("clean_mpn") or "").strip().upper()
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue
        asin_val = str(r.get("asin") or "").strip().upper()

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
        """, (
            VENDOR_NAME,
            gtin14,
            raw_upc,
            mpn,
            clean_title(r.get("title"))[:180],
            round(float(r["unit_cost"]), 4),
            1,
            str(r.get("direct_url") or "").strip(),
            asin_val,
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

        if cur.rowcount == 0:
            if len(asin_val) == 10:
                upd = cur.execute("""
                    UPDATE catalog_ingest_queue
                    SET asin = ?, updated_at = ?
                    WHERE vendor = ? AND gtin14 = ? AND (asin IS NULL OR TRIM(asin) = '')
                """, (asin_val, now_iso, VENDOR_NAME, gtin14))
                backfilled_asins += upd.rowcount

            if raw_upc:
                upd_u = cur.execute("""
                    UPDATE catalog_ingest_queue
                    SET raw_upc = ?, updated_at = ?
                    WHERE vendor = ? AND gtin14 = ? AND (raw_upc IS NULL OR LENGTH(TRIM(raw_upc)) < 11)
                """, (raw_upc, now_iso, VENDOR_NAME, gtin14))
                backfilled_upcs += upd_u.rowcount

    conn.commit()
    conn.close()
    if backfilled_asins or backfilled_upcs:
        logger.info(
            f"Backfilled {backfilled_asins} direct ASINs and {backfilled_upcs} raw_upc values into existing Affirma queue rows."
        )
    return inserted


def score_direct_asins_from_cache(records: List[Dict[str, Any]], blocked_brands: Set[str]) -> int:
    """Scores Affirma rows that already include an Amazon ASIN link against `candidate_cache`."""
    asin_records = [r for r in records if len(str(r.get("asin") or "")) == 10]
    if not asin_records or not os.path.exists(DB_PATH):
        return 0

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    vd_cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not vd_cols:
        conn.close()
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    promoted = 0
    quarantined = 0

    for rec in asin_records:
        asin = rec["asin"]
        cc = cur.execute("""
            SELECT title, brand, sales_rank, monthly_sold, drops_90,
                   COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS bb,
                   COALESCE(referral_pct, 0.15) AS ref_pct,
                   COALESCE(fba_fee, 0) AS fba_fee,
                   COALESCE(num_sellers, 3) AS num_sellers,
                   COALESCE(amazon_pack_qty, 1) AS amz_pack
            FROM candidate_cache
            WHERE asin = ?
        """, (asin,)).fetchone()
        if not cc:
            continue

        amz_title, amz_brand, bsr, ms, d90, bb, ref_pct, fba_fee, sellers, amz_pack = cc
        brand = amz_brand or rec["brand"]
        if is_brand_restricted(brand, blocked_brands):
            continue

        bb_val = float(bb or 0.0)
        if bb_val < 13.50:
            continue

        vel = int(ms or 0) or max(1, round((int(d90 or 0) / 3.0) * 1.15))
        if vel < int(MIN_VERIFIED_VELOCITY):
            continue

        pack_mult = max(1, int(amz_pack or 1))
        landed = round(float(rec["unit_cost"]) * pack_mult, 2)
        cogs_ratio = landed / bb_val if bb_val > 0 else 0.0
        r_pct = float(ref_pct or 0.15)
        if r_pct > 1.0:
            r_pct /= 100.0
        f_fee = float(fba_fee or 0.0) or round(min(6.75, max(3.68, bb_val * 0.15)), 2)

        net_profit = round(bb_val - (bb_val * r_pct) - f_fee - landed, 2)
        roi_pct = round((net_profit / max(0.01, landed)) * 100.0, 1)
        our_share = max(1, round(vel / float(max(2, int(sellers or 3)))))
        your_pool = round(our_share * net_profit, 2)

        if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 25.0 or your_pool < float(MIN_VERIFIED_PROFIT_POOL):
            continue

        order_tag = "[HAS UPC]" if rec.get("upc_raw") else "[ORDER BY MPN]"
        if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
            lead_status = "QUARANTINED_PACK_CHECK"
            conf_tier = "[QUARANTINED — SUB-15% COGS]"
            quarantined += 1
        else:
            lead_status = "ACTIVE" if roi_pct <= 150.0 else "MANUAL_REVIEW"
            conf_tier = "[VERIFIED WHOLESALE]"
            promoted += 1

        row_map = {
            "asin": asin,
            "title": clean_title(amz_title or rec["title"])[:180],
            "brand": norm_upper(brand),
            "vendor": VENDOR_NAME,
            "confidence_tier": conf_tier,
            "mpn": rec["clean_mpn"],
            "upc": rec["upc_raw"],
            "wholesale_cost": landed,
            "buy_box_price": bb_val,
            "net_profit": net_profit,
            "roi_pct": roi_pct,
            "roi_percent": roi_pct,
            "monthly_velocity": vel,
            "monthly_profit_pool": round(vel * net_profit, 2),
            "sales_rank": int(bsr or 0),
            "notes": f"{order_tag} Affirma Stock Sheet COGS ${landed:.2f} ({roi_pct:.1f}% ROI) | Your Pool ${your_pool:.2f}/mo | {rec['direct_url']}",
            "direct_url": rec["direct_url"],
            "status": lead_status,
            "created_at": now_iso,
            "updated_at": now_iso,
        }
        upsert_verified_deal_safe(conn, row_map)

    conn.commit()
    conn.close()
    if promoted or quarantined:
        logger.info(
            f"Direct-ASIN Affirma scoring: promoted={promoted} into verified_deals | quarantined={quarantined} (sub-15% COGS)."
        )
    return promoted


def main() -> None:
    parser = argparse.ArgumentParser(description="Affirma Distributors Stock Sheet Ingestor v3.8")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only ingest/enqueue (skip matcher & sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and sheet backlog push")
    parser.add_argument("--run-upc-hunter", action="store_true", help="Chain multipack_reverse_upc_hunter.py --vendors Affirma")
    args = parser.parse_args()

    lock_fp = open(INGEST_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another AffirmaIngest instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked_brands = load_blocked_brands()
        logger.info(f"Loaded {len(blocked_brands)} restricted brands into Affirma ingest IP filter.")
        logger.info("Fetching Affirma Distributors Stock Sheet from Google Sheets...")

        text = fetch_affirma_csv()
        reader = csv.reader(StringIO(text))
        all_rows = list(reader)

        header_idx = None
        for idx, row in enumerate(all_rows[:10]):
            normalized_cells = [re.sub(r"\s+", " ", c).strip().lower() for c in row]
            if "sku" in normalized_cells and any("wholesale" in c for c in normalized_cells):
                header_idx = idx
                break

        if header_idx is None:
            raise RuntimeError("Could not locate header row ('SKU', 'Wholesale Price') in Affirma CSV export.")

        headers = [re.sub(r"\s+", " ", h).strip() for h in all_rows[header_idx]]
        col_map = {h.lower(): i for i, h in enumerate(headers)}

        def get_col(row: List[str], *names: str) -> str:
            for n in names:
                idx = col_map.get(n.lower())
                if idx is not None and idx < len(row):
                    return row[idx].strip()
            return ""

        out_rows: List[Dict[str, Any]] = []
        skipped_ip = 0

        for row in all_rows[header_idx + 1:]:
            if not row or not any(c.strip() for c in row):
                continue

            sku = get_col(row, "SKU")
            title = clean_title(get_col(row, "Item Name"))
            base_price = parse_price(get_col(row, "Wholesale Price"))
            if not title or base_price <= 0.05:
                continue

            brand = infer_brand(title)
            if is_brand_restricted(brand, blocked_brands):
                skipped_ip += 1
                continue

            upc_raw = normalize_upc(get_col(row, "UPC"))
            gtin14 = upc_raw.zfill(14) if upc_raw else ""

            clean_mpn = extract_mpn(title, sku)
            moq_raw = re.sub(r"\D", "", get_col(row, "MOQ"))
            moq = int(moq_raw) if moq_raw else 1

            landed_unit_cost, moq_order_total, applied_discount = compute_landed_unit_cost(base_price, moq)

            amz_link = get_col(row, "Amazon links")
            asin_match = ASIN_RE.search(amz_link)
            asin = asin_match.group(1).upper() if asin_match else ""

            lookup_q = urllib.parse.quote_plus((sku or clean_mpn or upc_raw or title[:40]).strip())
            direct_url = f"https://www.affirmadistribution.com/catalogsearch/result/?q={lookup_q}"

            out_rows.append({
                "vendor": VENDOR_NAME,
                "brand": norm_upper(brand),
                "sku": sku or clean_mpn,
                "mpn": clean_mpn,
                "mpn_clean": clean_mpn,
                "clean_mpn": clean_mpn,
                "root_mpn": clean_mpn,
                "gtin14": gtin14,
                "upc_gtin14": gtin14,
                "upc": upc_raw,
                "upc_raw": upc_raw,
                "order_method": "HAS_UPC" if upc_raw else "ORDER_BY_MPN",
                "asin": asin,
                "title": title,
                "unit_cost": landed_unit_cost,
                "wholesale_cost": landed_unit_cost,
                "raw_cost": base_price,
                "uom": "EA",
                "pack_qty": 1,
                "case_qty": 1,
                "in_stock": "YES",
                "moq": moq,
                "moq_order_total": moq_order_total,
                "applied_moq_discount": applied_discount,
                "cost_tier_3k": round((base_price * 0.97) + AFFIRMA_FBA_FEE_PER_UNIT, 4),
                "cost_tier_5k": round((base_price * 0.96) + AFFIRMA_FBA_FEE_PER_UNIT, 4),
                "cost_tier_10k": round((base_price * 0.95) + AFFIRMA_FBA_FEE_PER_UNIT, 4),
                "cost_tier_15k": round((base_price * 0.93) + AFFIRMA_FBA_FEE_PER_UNIT, 4),
                "cost_tier_20k": round((base_price * 0.91) + AFFIRMA_FBA_FEE_PER_UNIT, 4),
                "fba_handled": "YES",
                "fba_prep_fee_per_unit": AFFIRMA_FBA_FEE_PER_UNIT,
                "category": get_col(row, "Product Category"),
                "offers": get_col(row, "Offers"),
                "direct_url": direct_url,
            })

        if out_rows:
            df_new = pd.DataFrame(out_rows)
            dfs = [df_new]
            if NORM_PQ.exists():
                try:
                    old_df = pd.read_parquet(NORM_PQ)
                    if "mpn_clean" in old_df.columns and "upc" in old_df.columns:
                        dfs.append(old_df)
                except Exception:
                    pass
            df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn_clean", "title"], keep="first")
            df.to_csv(OUTPUT_CSV, index=False)
            shutil.copy2(OUTPUT_CSV, INDEXED_CSV)
            df.to_csv(NORM_CSV, index=False)
            try:
                df.to_parquet(NORM_PQ, index=False)
            except Exception:
                pass

            enq = enqueue_to_sqlite(out_rows)
            promoted = score_direct_asins_from_cache(out_rows, blocked_brands)
            has_any_upc = any(bool(r.get("upc_raw")) for r in out_rows)
            logger.info(
                f"Saved {len(df)} open-brand Affirma SKUs to {OUTPUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} "
                f"(enqueued {enq:,} into SQLite queue | promoted {promoted} direct ASINs | "
                f"has_upcs={has_any_upc} | filtered {skipped_ip} restricted-brand rows)."
            )

            if args.run_pipeline and not args.skip_pipeline:
                pipeline_cmds: List[List[str]] = []
                if has_any_upc:
                    pipeline_cmds.append([
                        sys.executable,
                        str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                        "--vendors", VENDOR_NAME,
                        "--max-rows", "5000",
                    ])
                pipeline_cmds.extend([
                    [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                    [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
                ])
                for cmd in pipeline_cmds:
                    if Path(cmd[1]).exists():
                        subprocess.run(cmd, check=False)

        if args.run_upc_hunter and args.run_pipeline and out_rows and not args.skip_pipeline:
            hunter_script = ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"
            if hunter_script.exists():
                subprocess.run([sys.executable, str(hunter_script), "--vendors", "Affirma"], check=False)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
