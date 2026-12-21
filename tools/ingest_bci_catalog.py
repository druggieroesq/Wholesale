#!/usr/bin/env python3
"""
tools/ingest_bci_catalog.py (v3.7 — Strict UPC-Only + Canonical Schema + Unified IP Shield)
---------------------------------------------------------------------------------------------
Dedicated BCI Full Inventory Parser & Normalizer ('Inven5Full' schema):
- Strict UPC-required rule: skips rows without a valid normalized 12-digit UPC-A (`if not upc12: continue`).
- Adds canonical `order_method: "HAS_UPC"` field matching the v3.6/v3.7 pipeline schema.
- Reads `data/ip_blocklist.json` (`brands` with `status == "PERMANENT_BLOCK"` + `bci_restricted_vendor_numbers`).
- Creates/seeds SQLite `distributor_restricted_brands` for BCI (ZYMOX, AQUEON, FOXFARM, FOX FARM, EARTHBATH,
  WEE-WEE, WEE WEE, FOUR PAWS) and merges any uploaded `Full List - E-Com Restricted*.xlsx` directly into
  `data/ip_blocklist.json` in place while preserving the full dict schema.
- Purges any previously matched restricted deals (`BLOCKED_IP_BRAND` / `BCI_RESTRICTED`) and known OOS/discontinued
  SKUs (`B000Z3ODTG`, `02720`, `1PB-470BL12` -> `BCI_OOS_DISCONTINUED`) in SQLite `verified_deals`.
- Normalizes `0`-prefixed 13-digit GTINs to 12-digit UPC-A and runs `clean_title()` on `DESCRIPTION50`.
- Backfills missing `raw_upc` on existing `catalog_ingest_queue` rows for BCI.
- Automatically chains zero-Gemini `tools/spapi_upc_matcher.py --vendors BCI` before
  `auto_cross_catalog_matcher_daemon.py` and `push_full_backlog_to_sheet.py --batch-size 75`.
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
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "BCI"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] BCICatalogIngest: %(message)s"
)
logger = logging.getLogger("BCICatalogIngest")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
CATALOG_DIR = DATA_DIR / "catalogs"
INCOMING_DIR = CATALOG_DIR / "wholesale_catalogs" / "incoming"
INDEXED_DIR = CATALOG_DIR / "wholesale_catalogs" / "indexed"
PRIMARY_IP_FILE = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
INGEST_LOCK = Path("/tmp/ingest_bci.lock")

RESTRICTED_SUBBRAND_LINES: Set[str] = {
    "ROUDYBUSH",
    "AQUAVITRO",
    "CONTOUR CRATES",
    "TROPICAL CARNIVAL",
    "ZYMOX",
    "AQUEON",
    "FOXFARM",
    "FOX FARM",
    "EARTHBATH",
    "WEE-WEE",
    "WEE WEE",
    "FOUR PAWS",
}

BCI_SEEDED_RESTRICTIONS: List[Tuple[str, str, str]] = [
    ("BCI", "ZYMOX", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "AQUEON", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "FOXFARM", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "FOX FARM", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "EARTHBATH", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "WEE-WEE", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "WEE WEE", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
    ("BCI", "FOUR PAWS", "RESTRICTED VENDOR parent of WEE-WEE (2026-12-17)"),
]

BCI_OOS_DISCONTINUED_ASINS: Set[str] = {"B000Z3ODTG"}
BCI_OOS_DISCONTINUED_MPNS: Set[str] = {"02720", "1PB-470BL12"}


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and collapse extra whitespace."""
    t = html.unescape(str(text or ""))
    return re.sub(r"\s+", " ", t).strip()


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"\s{2,}[A-Z0-9]$", "", s.strip())
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def merge_restriction_sheet_into_ip_blocklist(ip_path: Path) -> None:
    """
    If an E-Com restriction workbook (*E-Com*Restricted*.xlsx) is placed in data/catalogs/
    or data/, merges all 3rd-party restricted brands and vendor IDs directly into `data/ip_blocklist.json`.
    """
    workbooks: List[Path] = []
    for search_dir in (CATALOG_DIR, DATA_DIR):
        if search_dir.exists():
            workbooks.extend(search_dir.rglob("*E-Com*Restricted*.xlsx"))
    if not workbooks:
        return

    existing_raw: Dict[str, Any] = {
        "version": datetime.now(timezone.utc).strftime("%Y.%m.%d"),
        "matching_mode": "EXACT_NORMALIZED_BRAND_FIELD",
        "bci_restricted_vendor_numbers": [],
        "brands": [],
    }
    if ip_path.exists():
        try:
            loaded = json.loads(ip_path.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(loaded, dict):
                existing_raw.update(loaded)
        except Exception:
            pass

    vendor_nums: Set[str] = {
        re.sub(r"\D", "", str(v))
        for v in existing_raw.get("bci_restricted_vendor_numbers", [])
        if re.sub(r"\D", "", str(v))
    }

    brand_map: Dict[str, Dict[str, Any]] = {}
    for entry in existing_raw.get("brands", []):
        if isinstance(entry, dict):
            b_norm = norm_brand(entry.get("brand", ""))
            if b_norm:
                brand_map[b_norm] = entry

    added_brands = 0
    for wb in workbooks:
        try:
            rdf = pd.read_excel(wb, sheet_name=0, dtype=str)
            for _, r in rdf.iterrows():
                v_raw = str(r.get("Vendor Name") or "").strip()
                v_num = re.sub(r"\D", "", str(r.get("Vendor #") or ""))
                note = str(r.get("Notes") or "").strip()
                n_low = note.lower()
                if not v_raw or n_low in ("no restrictions", "no wal mart", ""):
                    continue

                if "roudybush" in n_low:
                    targets = ["ROUDYBUSH"]
                elif "aquavitro" in n_low:
                    targets = ["AQUAVITRO"]
                elif "contour crates" in n_low:
                    targets = ["CONTOUR CRATES"]
                elif "tropical carnival" in n_low:
                    targets = ["TROPICAL CARNIVAL"]
                else:
                    targets = [norm_brand(v_raw)]
                    if v_num:
                        vendor_nums.add(v_num)

                for t_brand in targets:
                    if not t_brand:
                        continue
                    if t_brand not in brand_map or brand_map[t_brand].get("status") != "PERMANENT_BLOCK":
                        added_brands += 1
                    brand_map[t_brand] = {
                        "brand": t_brand,
                        "reason": f"BCI 3rd-Party Restricted: {note}",
                        "status": "PERMANENT_BLOCK",
                    }
        except Exception as exc:
            logger.warning(f"Restriction workbook merge notice ({wb.name}): {exc}")

    if added_brands > 0:
        existing_raw["version"] = datetime.now(timezone.utc).strftime("%Y.%m.%d")
        existing_raw["bci_restricted_vendor_numbers"] = sorted(vendor_nums)
        existing_raw["brands"] = sorted(brand_map.values(), key=lambda x: str(x.get("brand", "")))
        ip_path.parent.mkdir(parents=True, exist_ok=True)
        ip_path.write_text(json.dumps(existing_raw, indent=2), encoding="utf-8")
        logger.info(f"Merged +{added_brands} restricted brands into {ip_path} (total={len(brand_map)}).")


def ensure_and_load_distributor_restricted_brands() -> Set[str]:
    """Ensures SQLite `distributor_restricted_brands` exists, seeds BCI blocks, and returns normalized brands."""
    out: Set[str] = {norm_brand(b) for _, b, _ in BCI_SEEDED_RESTRICTIONS}
    if not os.path.exists(DB_PATH):
        return out
    try:
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS distributor_restricted_brands (
                vendor TEXT NOT NULL,
                brand TEXT NOT NULL,
                reason TEXT,
                added_at TEXT DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (vendor, brand)
            )
        """)
        cur.executemany(
            "INSERT OR IGNORE INTO distributor_restricted_brands (vendor, brand, reason) VALUES (?, ?, ?)",
            BCI_SEEDED_RESTRICTIONS,
        )
        for (b,) in cur.execute(
            "SELECT brand FROM distributor_restricted_brands WHERE UPPER(vendor) = 'BCI'"
        ):
            nb = norm_brand(b)
            if nb:
                out.add(nb)
        conn.commit()
        conn.close()
    except Exception as exc:
        logger.warning(f"distributor_restricted_brands sync notice: {exc}")
    return out


def load_unified_ip_blocklist() -> Tuple[Set[str], Set[str]]:
    merge_restriction_sheet_into_ip_blocklist(PRIMARY_IP_FILE)

    blocked_brands: Set[str] = set(RESTRICTED_SUBBRAND_LINES)
    blocked_brands |= ensure_and_load_distributor_restricted_brands()
    blocked_vendor_nums: Set[str] = set()

    for p in (PRIMARY_IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(raw, list):
                blocked_brands |= {norm_brand(b) for b in raw if isinstance(b, str) and b.strip()}
            elif isinstance(raw, dict):
                blocked_brands |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if isinstance(b, str) and b.strip()}
                blocked_vendor_nums |= {
                    re.sub(r"\D", "", str(v))
                    for v in raw.get("bci_restricted_vendor_numbers", [])
                    if re.sub(r"\D", "", str(v))
                }
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked_brands.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        b_name = norm_brand(entry.get("brand", ""))
                        if b_name:
                            blocked_brands.add(b_name)
        except Exception as exc:
            logger.warning(f"Blocklist load notice on {p}: {exc}")

    return blocked_brands, blocked_vendor_nums


def is_bci_restricted(
    brand: str,
    title: str,
    vendor_num: str,
    blocked_brands: Set[str],
    blocked_vendor_nums: Set[str],
) -> bool:
    v_digits = re.sub(r"\D", "", str(vendor_num or ""))
    if v_digits and v_digits in blocked_vendor_nums:
        return True

    b = norm_brand(brand)
    t = norm_brand(title)
    if not b or b in (VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked_brands:
        return True

    for sub in RESTRICTED_SUBBRAND_LINES:
        if sub in b or sub in t:
            return True

    for blk in blocked_brands:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def purge_restricted_deals_in_db(blocked_brands: Set[str]) -> int:
    """Marks any previously saved deals matching ip_blocklist.json or BCI OOS/discontinued SKUs."""
    if not blocked_brands or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)")}
    mpn_expr = "COALESCE(mpn, '')" if "mpn" in cols else "''"
    rows = cur.execute(f"""
        SELECT asin, brand, title, COALESCE(vendor, ''), {mpn_expr}
        FROM verified_deals
        WHERE status NOT IN ('REJECTED', 'BLOCKED_IP_BRAND', 'BCI_RESTRICTED', 'BCI_OOS_DISCONTINUED')
    """).fetchall()

    purged = 0
    oos_purged = 0
    now_iso = datetime.now(timezone.utc).isoformat()
    for asin, brand, title, vendor, mpn in rows:
        v_up = str(vendor or "").upper()
        a_up = str(asin or "").upper()
        m_up = str(mpn or "").upper()

        if v_up == VENDOR_NAME and (a_up in BCI_OOS_DISCONTINUED_ASINS or m_up in BCI_OOS_DISCONTINUED_MPNS):
            cur.execute(
                "UPDATE verified_deals SET status = 'BCI_OOS_DISCONTINUED', updated_at = ? WHERE asin = ?",
                (now_iso, asin),
            )
            oos_purged += 1
        elif is_bci_restricted(brand, title, "", blocked_brands, set()):
            cur.execute(
                "UPDATE verified_deals SET status = 'BLOCKED_IP_BRAND', updated_at = ? WHERE asin = ?",
                (now_iso, asin),
            )
            purged += 1

    conn.commit()
    conn.close()
    if purged > 0 or oos_purged > 0:
        logger.info(
            f"Purged {purged} restricted deals (-> BLOCKED_IP_BRAND) and "
            f"{oos_purged} dead BCI SKUs (-> BCI_OOS_DISCONTINUED)."
        )
    return purged + oos_purged


def clean_upc12(val: Any) -> str:
    """Normalizes barcodes to 12-digit UPC-A (strips leading '0' from 0-prefixed 13-digit GTINs)."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    s = str(val).strip()
    if "e+" in s.lower():
        try:
            s = f"{int(float(s))}"
        except Exception:
            pass
    if s.endswith(".0"):
        s = s[:-2]
    digits = re.sub(r"\D", "", s)
    if len(digits) < 8 or len(set(digits)) <= 1:
        return ""
    if len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits.zfill(12) if len(digits) <= 12 else digits


def find_bci_workbook(explicit_path: str = "") -> Path:
    if explicit_path:
        p = Path(explicit_path)
        if p.exists():
            return p
    for search_dir in (CATALOG_DIR, DATA_DIR, ROOT_DIR):
        if not search_dir.exists():
            continue
        matches = sorted(search_dir.rglob("*BCI*Full*Inventory*.xlsx"), key=lambda x: x.stat().st_mtime, reverse=True)
        if matches:
            return matches[0]
        matches_any = sorted(search_dir.rglob("*BCI*.xlsx"), key=lambda x: x.stat().st_mtime, reverse=True)
        if matches_any:
            return matches_any[0]
    raise FileNotFoundError("No BCI Inventory .xlsx file found in data/catalogs/.")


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
    backfilled_upcs = 0
    for r in records:
        raw_upc = str(r.get("upc") or "").strip()
        if not raw_upc or len(raw_upc) not in (12, 13, 14):
            continue
        mpn = str(r.get("mpn") or r.get("bci_item") or "").strip().upper()
        gtin14 = raw_upc.zfill(14)

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            VENDOR_NAME,
            gtin14,
            raw_upc,
            mpn,
            clean_title(r.get("title"))[:180],
            round(float(r["unit_cost"]), 4),
            1,
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

        # Backfill missing raw_upc if row existed previously with blank raw_upc
        if cur.rowcount == 0 and raw_upc:
            upd = cur.execute("""
                UPDATE catalog_ingest_queue
                SET raw_upc = ?, updated_at = ?
                WHERE vendor = ? AND gtin14 = ? AND (raw_upc IS NULL OR LENGTH(TRIM(raw_upc)) < 11)
            """, (raw_upc, now_iso, VENDOR_NAME, gtin14))
            backfilled_upcs += upd.rowcount

    conn.commit()
    conn.close()
    if backfilled_upcs:
        logger.info(f"Backfilled {backfilled_upcs} missing raw_upc values into existing BCI queue rows.")
    return inserted


def ingest_bci_workbook(
    feed_path: str = "",
    min_qty_on_hand: int = 1,
    max_weight_lbs: float = 10.0,
    skip_pipeline: bool = False,
) -> Path:
    blocked_brands, blocked_vendor_nums = load_unified_ip_blocklist()
    purge_restricted_deals_in_db(blocked_brands)

    xlsx_path = find_bci_workbook(feed_path)
    INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    INDEXED_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(
        f"Reading BCI workbook '{xlsx_path.name}' (sheet: Inven5Full) against unified ip_blocklist.json "
        f"({len(blocked_brands)} blocked brands, {len(blocked_vendor_nums)} restricted vendor IDs)..."
    )
    xl = pd.ExcelFile(xlsx_path, engine="openpyxl")
    target_sheet = "Inven5Full" if "Inven5Full" in xl.sheet_names else xl.sheet_names[0]
    df = xl.parse(target_sheet, dtype=str)
    df.columns = [str(c).strip().upper() for c in df.columns]

    normalized_rows: List[Dict[str, Any]] = []
    skipped_oos = 0
    skipped_display = 0
    skipped_ip = 0
    skipped_heavy = 0
    skipped_no_upc = 0

    for _, row in df.iterrows():
        active_code = str(row.get("ACTIVERECORDCODE", "A")).strip().upper()
        if active_code and active_code != "A":
            continue

        std_code = str(row.get("STD", "EA")).strip().upper()
        desc50 = clean_title(row.get("DESCRIPTION50", ""))
        if std_code == "DS" or "DISPLAY" in desc50.upper():
            skipped_display += 1
            continue

        try:
            qty_on_hand = int(float(str(row.get("QTYONHAND", "0")).strip() or 0))
        except ValueError:
            qty_on_hand = 0

        if qty_on_hand < min_qty_on_hand:
            skipped_oos += 1
            continue

        brand = str(row.get("BRAND") or row.get("MANUFACTURER") or "").strip()
        vendor_num = str(row.get("VENDOR") or row.get("VENDORNUMBER") or row.get("VENDNUM") or "").strip()
        if not brand or is_bci_restricted(brand, desc50, vendor_num, blocked_brands, blocked_vendor_nums):
            skipped_ip += 1
            continue

        try:
            weight_lbs = float(str(row.get("WEIGHT", "1.0")).strip() or 1.0)
        except ValueError:
            weight_lbs = 1.0

        if weight_lbs > max_weight_lbs:
            skipped_heavy += 1
            continue

        # Strict UPC-required rule for BCI
        upc12 = clean_upc12(row.get("UPC12")) or clean_upc12(row.get("UPC10"))
        if not upc12:
            skipped_no_upc += 1
            continue

        mfg_num = str(row.get("MFGNUMBER", "")).strip().upper()
        bci_item = str(row.get("ITEM", "")).strip().upper()

        if mfg_num in BCI_OOS_DISCONTINUED_MPNS or bci_item in BCI_OOS_DISCONTINUED_MPNS:
            skipped_oos += 1
            continue

        valid_prices: List[float] = []
        for p_col in ("PRICE", "DEALERPRICE"):
            raw_p = str(row.get(p_col, "")).replace("$", "").replace(",", "").strip()
            try:
                val_p = float(raw_p)
                if val_p > 0.05:
                    valid_prices.append(val_p)
            except ValueError:
                continue

        if not valid_prices:
            continue
        tier_price = min(valid_prices)

        try:
            case_qty = int(float(str(row.get("CASEQTY", "1")).strip() or 1))
        except ValueError:
            case_qty = 1

        mpn_val = mfg_num or bci_item
        mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_val)
        gtin14 = upc12.zfill(14)
        lookup_q = urllib.parse.quote_plus((bci_item or mfg_num or upc12).strip())
        direct_url = f"https://www.bcidist.com/search?q={lookup_q}"

        normalized_rows.append({
            "vendor": VENDOR_NAME,
            "bci_item": bci_item,
            "sku": bci_item or mpn_val,
            "upc": upc12,
            "gtin14": gtin14,
            "upc_gtin14": gtin14,
            "mpn": mpn_val,
            "mpn_clean": mpn_alnum,
            "clean_mpn": mpn_alnum,
            "order_method": "HAS_UPC",
            "brand": norm_brand(brand),
            "title": desc50,
            "unit_cost": round(tier_price, 4),
            "wholesale_cost": round(tier_price, 4),
            "pack_qty": 1,
            "case_qty": max(1, case_qty),
            "in_stock": "YES",
            "qty_on_hand": qty_on_hand,
            "weight_lbs": round(weight_lbs, 2),
            "direct_url": direct_url,
        })

    out_csv = INDEXED_DIR / "bci_normalized_index.csv"
    out_norm_csv = INDEXED_DIR / "bci_normalized.csv"
    out_norm_pq = INDEXED_DIR / "bci_normalized.parquet"
    out_catalog_csv = INDEXED_DIR / "BCI_Catalog.csv"
    in_catalog_csv = INCOMING_DIR / "BCI_Catalog.csv"

    out_df = pd.DataFrame(normalized_rows)
    if not out_df.empty:
        out_df = out_df.drop_duplicates(subset=["upc", "mpn_clean"], keep="first")

    out_df.to_csv(out_csv, index=False)
    shutil.copy2(out_csv, out_norm_csv)
    shutil.copy2(out_csv, out_catalog_csv)
    shutil.copy2(out_csv, in_catalog_csv)
    try:
        out_df.to_parquet(out_norm_pq, index=False)
    except Exception:
        pass

    enq = enqueue_to_sqlite(normalized_rows)
    logger.info(
        f"BCI Normalization Complete: {len(out_df):,} open-brand in-stock UPC SKUs saved to {out_csv.name} & {out_norm_pq.name} "
        f"(enqueued {enq:,} into SQLite queue | Skipped: {skipped_oos:,} OOS, {skipped_display:,} displays, "
        f"{skipped_heavy:,} >{max_weight_lbs}lb, {skipped_no_upc:,} missing UPC, {skipped_ip:,} 3rd-party/IP-restricted)."
    )

    if not skip_pipeline and len(out_df) > 0:
        for cmd in (
            # 1. Zero-Gemini universal SP-API UPC batch matcher scoped to BCI
            [
                sys.executable,
                str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                "--vendors", VENDOR_NAME,
                "--max-rows", "15000",
            ],
            # 2. Cross-catalog matcher daemon fallback
            [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
            # 3. Sheet sync
            [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
        ):
            if Path(cmd[1]).exists():
                logger.info(f"Running {Path(cmd[1]).name} against fresh BCI index...")
                subprocess.run(cmd, check=False)

    return out_csv


def main() -> None:
    parser = argparse.ArgumentParser(description="BCI Full Inventory ('Inven5Full') Normalizer v3.7")
    parser.add_argument("--feed", type=str, default="", help="Optional path to BCI .xlsx file")
    parser.add_argument("--min-qty", type=int, default=1, help="Minimum QTYONHAND required")
    parser.add_argument("--max-weight", type=float, default=10.0, help="Maximum unit weight in lbs")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only normalize/enqueue (skip matcher & sheet sync)")
    args = parser.parse_args()

    lock_fp = open(INGEST_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another BCICatalogIngest instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        ingest_bci_workbook(
            feed_path=args.feed,
            min_qty_on_hand=args.min_qty,
            max_weight_lbs=args.max_weight,
            skip_pipeline=args.skip_pipeline,
        )
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
