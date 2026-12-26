#!/usr/bin/env python3
"""
tools/ingest_contarmarket_catalog.py (v3.2 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Gate)
----------------------------------------------------------------------------------------------------------
Upgrades in v3.2:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Gates downstream `auto_cross_catalog_matcher_daemon.py` and `push_full_backlog_to_sheet.py`
  behind explicit `--run-pipeline` flag (prevents Keepa token contention).
- Fixes `is_blocked()` to use exact brand or word-boundary match instead of raw substring.
- Adds `clean_title()` ingest hygiene and 13->12 EAN->UPC normalization.
- Guards Parquet merge against legacy rows missing `upc` / `mpn_clean` columns.
"""

import argparse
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

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ContarmarketIngestor: %(message)s",
)
logger = logging.getLogger("ContarmarketIngestor")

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

OUT_CSV = INCOMING_DIR / "Contarmarket_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Contarmarket_Catalog.csv"
NORM_CSV = INDEXED_DIR / "contarmarket_normalized.csv"
NORM_PQ = INDEXED_DIR / "contarmarket_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
INGEST_LOCK = Path("/tmp/ingest_contarmarket.lock")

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


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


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
    """v3.2: Exact brand or word-boundary match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in ("CONTARMARKET", "UNKNOWN", "GENERIC", "NA"):
        return False
    if b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def parse_float(val: Any) -> float:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return 0.0
    cleaned = re.sub(r"[^0-9.]", "", str(val))
    try:
        return float(cleaned) if cleaned else 0.0
    except ValueError:
        return 0.0


def parse_pack_qty(row: pd.Series, title: str) -> int:
    for col in row.index:
        c_low = str(col).lower()
        if any(k in c_low for k in ["pack", "case", "qty", "units_per", "count"]):
            v = int(parse_float(row[col]))
            if 1 <= v <= 144:
                return v
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs)\b", title, re.I)
    if m:
        v = int(m.group(1))
        if 1 <= v <= 144:
            return v
    return 1


def pick_column(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    norm_map = {re.sub(r"[^a-z0-9]", "", str(c).lower()): c for c in df.columns}
    for cand in candidates:
        key = re.sub(r"[^a-z0-9]", "", cand.lower())
        if key in norm_map:
            return norm_map[key]
    for cand in candidates:
        key = re.sub(r"[^a-z0-9]", "", cand.lower())
        for norm_col, orig_col in norm_map.items():
            if key in norm_col:
                return orig_col
    return None


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """v3.2: Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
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


def keepa_get_with_retry(url: str, params: Dict[str, Any], max_retries: int = 20) -> Dict[str, Any]:
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=40)
        except Exception as exc:
            logger.warning(f"Keepa network error ({exc}); retrying in 8s...")
            time.sleep(8)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                refill_ms = int(resp.json().get("refillIn") or 0)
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
            logger.info(f"[KEEPA-THROTTLE] tokensLeft={tokens_left}; pausing {wait_sec}s for refill...")
            time.sleep(wait_sec)
        return data

    raise RuntimeError("Keepa API rate limit persisted after max retries.")


def fetch_keepa_by_upcs(upcs: List[str], blocked: Set[str]) -> Dict[str, Dict[str, Any]]:
    if not KEEPA_API_KEY or not upcs:
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    unique_upcs = list(dict.fromkeys(upcs))

    for i in range(0, len(unique_upcs), 50):
        batch = unique_upcs[i : i + 50]
        params = {
            "key": KEEPA_API_KEY,
            "domain": 1,
            "code": ",".join(batch),
            "stats": 90,
            "history": 0,
        }
        try:
            payload = keepa_get_with_retry("https://api.keepa.com/product", params=params)
            for prod in payload.get("products") or []:
                asin = str(prod.get("asin") or "").strip().upper()
                if not asin:
                    continue
                brand = str(prod.get("brand") or "").strip()
                if brand and is_blocked(brand, blocked):
                    continue

                pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
                if pkg_weight_g and (pkg_weight_g / 453.592) > 10.0:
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
                fba_sellers = max(0, int(stats.get("offerCountFBA") or 0))
                fbm_sellers = max(0, int(stats.get("offerCountFBM") or 0))
                total_sellers = max(
                    fba_sellers + fbm_sellers,
                    int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
                )
                monthly_sold = prod.get("monthlySold") or 0
                drops_90 = stats.get("salesRankDrops90") or 0
                fba_fees = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
                record = {
                    "asin": asin,
                    "title": clean_title(prod.get("title") or ""),
                    "brand": brand,
                    "category": (prod.get("categoryTree") or [{}])[0].get("name", ""),
                    "buy_box_price": round(bb_cents / 100.0, 2),
                    "avg90_bb": round(avg90_cents / 100.0, 2),
                    "sales_rank": int(bsr),
                    "competitive_fba": fba_sellers,
                    "fbm_sellers": fbm_sellers,
                    "total_sellers": total_sellers,
                    "monthly_velocity": int(monthly_sold),
                    "drops_90": int(drops_90),
                    "fba_fee": round(fba_fees / 100.0, 2) if fba_fees > 0 else 0.0,
                }
                for code_field in ("upcList", "eanList"):
                    for c in prod.get(code_field) or []:
                        nc = normalize_upc(c)
                        if nc:
                            out[nc] = record
        except Exception as exc:
            logger.warning(f"Keepa batch failed: {exc}")
        time.sleep(1.0)
    return out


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
    for r in records:
        raw_upc = normalize_upc(r.get("upc"))
        mpn = str(r.get("sku") or "").strip().upper()
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "CONTARMARKET",
            gtin14,
            raw_upc,
            mpn,
            clean_title(r.get("title") or "")[:180],
            round(float(r["single_unit_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def save_verified_deals_to_sqlite(leads: List[Dict[str, Any]]) -> int:
    if not leads or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")

    now_iso = datetime.now(timezone.utc).isoformat()
    saved = 0
    for item in leads:
        row_map = {
            "asin": item["asin"],
            "title": clean_title(item["title"])[:180],
            "brand": norm_brand(item["brand"]),
            "vendor": "CONTARMARKET",
            "confidence_tier": "[VERIFIED WHOLESALE]",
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
        saved += upsert_verified_deal_safe(conn, row_map)

    conn.commit()
    conn.close()
    return saved


def push_to_sheets_safe(leads: List[Dict[str, Any]]) -> None:
    if not leads or not WEBHOOK_URL:
        return
    sheet_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(sheet_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk = leads[i : i + 40]
            is_last = (i + 40) >= len(leads)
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


def load_catalog(filepath: str) -> pd.DataFrame:
    if filepath.lower().endswith((".xlsx", ".xls")):
        xls = pd.ExcelFile(filepath)
        return pd.read_excel(filepath, sheet_name=xls.sheet_names[0])
    return pd.read_csv(filepath)


def resolve_catalog_files(explicit_path: Optional[str]) -> List[str]:
    if explicit_path:
        return [explicit_path]
    if not INCOMING_DIR.exists():
        return []
    return sorted(
        [
            str(p)
            for p in INCOMING_DIR.iterdir()
            if p.is_file()
            and "contar" in p.name.lower()
            and p.suffix.lower() in (".csv", ".xlsx", ".xls")
        ]
    )


def process_catalog_file(filepath: str, blocked: Set[str], args: argparse.Namespace) -> int:
    logger.info(f"Processing Contarmarket catalog: {filepath}")
    df = load_catalog(filepath)
    upc_col = pick_column(df, ["upc", "barcode", "ean", "gtin"])
    sku_col = pick_column(df, ["sku", "item_code", "code", "model"])
    title_col = pick_column(df, ["title", "product_name", "description", "name"])
    brand_col = pick_column(df, ["brand", "manufacturer", "vendor"])
    reg_price_col = pick_column(df, ["price", "regular_price", "wholesale_price", "pack_price", "cost"])
    plus_price_col = pick_column(df, ["contarplus", "member_price", "plus_price", "vip_price"])
    stock_col = pick_column(df, ["stock", "available", "qty_available", "inventory", "status"])

    if not upc_col or not reg_price_col:
        logger.warning(f"Skipping {filepath}: missing UPC or Price column. Found: {list(df.columns)}")
        return 0

    catalog_rows: List[Dict[str, Any]] = []
    for _, row in df.iterrows():
        upc = normalize_upc(row.get(upc_col))
        if not upc:
            continue
        if stock_col:
            st_val = str(row.get(stock_col) or "").strip().lower()
            if st_val in ("0", "out of stock", "sold out", "false", "no"):
                continue

        title = clean_title(row.get(title_col) or "") if title_col else ""
        brand = str(row.get(brand_col) or "").strip() if brand_col else ""
        if brand and is_blocked(brand, blocked):
            continue
        sku = str(row.get(sku_col) or "").strip() if sku_col else ""
        pack_qty = parse_pack_qty(row, title)

        reg_pack_price = parse_float(row.get(reg_price_col))
        plus_pack_price = parse_float(row.get(plus_price_col)) if plus_price_col else 0.0
        base_pack_price = plus_pack_price if (args.contarplus and plus_pack_price > 0) else reg_pack_price
        if base_pack_price <= 0:
            continue

        net_pack_cost = base_pack_price * (1.0 - args.contarpay_credit)
        single_unit_cost = (net_pack_cost / pack_qty) + args.inbound_per_unit
        lookup = sku or upc
        direct_url = f"https://contarmarket.com/search?q={urllib.parse.quote_plus(lookup)}"
        mpn_val = (sku or upc).upper()
        mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_val)

        catalog_rows.append({
            "vendor": "CONTARMARKET",
            "upc": upc,
            "upc_gtin14": upc.zfill(14),
            "gtin14": upc.zfill(14),
            "sku": sku or mpn_val,
            "mpn": mpn_val,
            "mpn_clean": mpn_alnum,
            "clean_mpn": mpn_alnum,
            "title": title,
            "brand": norm_brand(brand) if brand else "CONTARMARKET",
            "pack_qty": pack_qty,
            "case_qty": pack_qty,
            "base_pack_price": base_pack_price,
            "single_unit_cost": round(single_unit_cost, 4),
            "unit_cost": round(single_unit_cost, 4),
            "wholesale_cost": round(single_unit_cost, 4),
            "in_stock": "YES",
            "direct_url": direct_url,
        })

    if not catalog_rows:
        logger.warning(f"No valid IP-clean UPC rows found in {filepath}.")
        return 0

    df_new = pd.DataFrame(catalog_rows)
    dfs = [df_new]
    if NORM_PQ.exists():
        try:
            old_df = pd.read_parquet(NORM_PQ)
            if "upc" in old_df.columns and "mpn_clean" in old_df.columns:
                dfs.append(old_df)
        except Exception:
            pass

    norm_df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["upc", "mpn_clean"], keep="first")
    if not args.dry_run:
        norm_df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        norm_df.to_csv(NORM_CSV, index=False)
        try:
            norm_df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        enq = enqueue_to_sqlite(catalog_rows)
        logger.info(f"Exported {len(norm_df):,} Contarmarket SKUs -> {INDEXED_CSV} & {NORM_PQ} (enqueued {enq:,} into SQLite queue).")

    logger.info(f"Loaded {len(catalog_rows)} valid Contarmarket UPC rows. Querying Keepa...")
    keepa_map = fetch_keepa_by_upcs([r["upc"] for r in catalog_rows], blocked=blocked)
    logger.info(f"Matched {len(keepa_map)} UPCs to Amazon ASINs.")

    qualified_leads: List[Dict[str, Any]] = []
    for item in catalog_rows:
        kp = keepa_map.get(item["upc"])
        if not kp or kp["buy_box_price"] < 12.0 or kp["total_sellers"] < 2:
            continue

        amz_title = kp["title"] or item["title"]
        m_amz = re.search(r"(\d+)\s*[- ]*(?:pack|pk|count|ct|pcs|set|bundle)\b", amz_title, re.I)
        amz_pack = int(m_amz.group(1)) if m_amz and int(m_amz.group(1)) <= 48 else 1
        landed_bundle_cogs = round(item["single_unit_cost"] * amz_pack, 2)

        bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
        if landed_bundle_cogs >= bb:
            continue

        ref_fee = round(bb * 0.15, 2)
        base_fba = kp["fba_fee"] if kp["fba_fee"] > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
        fba_fee = round(base_fba + (base_fba * 0.035) + (0.38 if bb < 15.0 else 0.0), 2)
        net_profit = round(bb - ref_fee - fba_fee - landed_bundle_cogs, 2)
        if net_profit < float(MIN_VERIFIED_NET_PROFIT):
            continue

        roi_pct = round((net_profit / landed_bundle_cogs) * 100.0, 1)
        if roi_pct < 25.0 or roi_pct > 350.0:
            continue

        vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
        our_share = max(1, round(vel / float(max(2, kp["competitive_fba"] + 1))))
        our_monthly_profit = round(our_share * net_profit, 2)
        if vel < int(MIN_VERIFIED_VELOCITY) or our_monthly_profit < float(MIN_VERIFIED_PROFIT_POOL):
            continue

        qualified_leads.append({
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
            "days_to_fba": 7,
            "buy_box_price": bb,
            "avg90_bb": kp["avg90_bb"],
            "wholesale_cost": landed_bundle_cogs,
            "vendor_unit_cost": round(item["single_unit_cost"], 2),
            "net_profit": net_profit,
            "roi_pct": roi_pct,
            "monthly_profit_pool": round(vel * net_profit, 2),
            "vendor": "CONTARMARKET",
            "mpn": item["mpn"],
            "upc": item["upc"],
            "direct_url": item["direct_url"],
            "notes": (
                f"CONTARMARKET SKU {item['sku']} (UPC {item['upc']}) | "
                f"${item['single_unit_cost']:.2f}/unit x {amz_pack}-pk = ${landed_bundle_cogs:.2f} COGS | "
                f"{roi_pct:.1f}% ROI | ${our_monthly_profit:,.0f}/mo Our Share | {item['direct_url']}"
            ),
        })

    logger.info(f"{len(qualified_leads)} leads passed the 30 u/mo, $2.50/u net, 25% ROI & $100/mo Our-Share gate.")
    if not args.dry_run and qualified_leads:
        save_verified_deals_to_sqlite(qualified_leads)
        push_to_sheets_safe(qualified_leads)

    return len(catalog_rows) + len(qualified_leads)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Contarmarket CSV/XLSX catalog into pipeline v3.2")
    parser.add_argument("filepath", nargs="?", default=None, help="Optional path to Contarmarket CSV or XLSX file")
    parser.add_argument(
        "--no-contarplus",
        action="store_false",
        dest="contarplus",
        default=True,
        help="Use regular price instead of ContarPlus+",
    )
    parser.add_argument("--contarpay-credit", type=float, default=0.02, help="Extra ACH/Zelle credit (default 0.02 = 2%)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Est. inbound shipping/prep per unit ($)")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run downstream daemon & sheet backlog push")
    args = parser.parse_args()

    lock_fp = open(INGEST_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ContarmarketIngestor instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        files = resolve_catalog_files(args.filepath)
        if not files:
            logger.info(f"No Contarmarket catalog files found in {INCOMING_DIR}; skipping until catalog is uploaded.")
            return

        total_processed = 0
        for fpath in files:
            total_processed += process_catalog_file(fpath, blocked, args)

        if args.run_pipeline and not args.dry_run and total_processed > 0:
            for cmd in (
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
            ):
                if Path(cmd[1]).exists():
                    subprocess.run(cmd, check=False)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
