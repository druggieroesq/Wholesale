#!/usr/bin/env python3
"""
tools/parse_grainger_pdf.py (v3.7 — Word-Boundary IP Shield + --run-pipeline Gate)
-----------------------------------------------------------------------------------
Upgrades in v3.7:
- Gates downstream `auto_cross_catalog_matcher_daemon.py` and `push_full_backlog_to_sheet.py`
  behind explicit `--run-pipeline` flag (prevents Keepa token contention).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on `brand` only
  (removes raw substring matching against `title` to avoid false-positive drops).
- Preserves v3.6 chunked multiprocessing PDF extraction, <45-lb regex, `clean_title()`,
  canonical `Grainger_Catalog.csv` / `grainger_normalized.parquet` export, and SQLite enqueue.
"""

import argparse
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
from multiprocessing import Pool
from pathlib import Path
from typing import Any, Dict, List, Set

import pandas as pd
from dotenv import load_dotenv

try:
    import pdfplumber
except ImportError:
    print("pdfplumber missing. Installing dependencies...")
    os.system("pip install -q pdfplumber pandas pyarrow")
    import pdfplumber

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "GRAINGER"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] GraingerPDFParser: %(message)s",
)
logger = logging.getLogger("GraingerPDFParser")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
CACHE_DB_PATH = str(DATA_DIR / "grainger_parsed_cache.db")
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

OUT_CSV = INCOMING_DIR / "Grainger_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Grainger_Catalog.csv"
NORM_CSV = INDEXED_DIR / "grainger_normalized.csv"
NORM_PQ = INDEXED_DIR / "grainger_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"

# Fixed regex: catches 45-49, 50-99, and 100+ lb items
HEAVY_REGEX = re.compile(
    r"\b(?:4[5-9]|[5-9]\d|\d{3,})\s*-?\s*(?:LB|LBS|POUND|POUNDS)\b",
    re.IGNORECASE,
)


def clean_title(text: Any) -> str:
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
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


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    """v3.7: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in ("GRAINGER", "GRAINGER MRO", "UNKNOWN", "GENERIC", "NA"):
        return False
    if b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def init_db() -> None:
    os.makedirs(os.path.dirname(CACHE_DB_PATH), exist_ok=True)
    with sqlite3.connect(CACHE_DB_PATH, timeout=60.0) as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS grainger_items (
                item_number TEXT PRIMARY KEY,
                mpn TEXT,
                brand TEXT,
                description TEXT,
                wholesale_cost REAL,
                page_num INTEGER
            )
        """)


def parse_page_chunk(args):
    pdf_path, start_page, end_page = args
    extracted = []

    # Common Grainger item number pattern (e.g., 4BY42, 10A123, 1A001)
    item_pat = re.compile(r"\b([0-9][A-Z0-9]{3,7})\b")
    price_pat = re.compile(r"\$([0-9]{1,4}(?:,[0-9]{3})*\.[0-9]{2})")

    try:
        with pdfplumber.open(pdf_path) as pdf:
            for page_idx in range(start_page, min(end_page, len(pdf.pages))):
                page = pdf.pages[page_idx]
                text = page.extract_text() or ""

                # 1. Check structured tables first
                tables = page.extract_tables() or []
                for table in tables:
                    for row in table:
                        clean_row = [str(c).strip() for c in row if c]
                        row_text = clean_title(" ".join(clean_row))
                        item_match = item_pat.search(row_text)
                        price_match = price_pat.search(row_text)

                        if item_match and price_match:
                            desc = row_text[:180]
                            if HEAVY_REGEX.search(desc):
                                continue
                            price_val = float(price_match.group(1).replace(",", ""))
                            if not (0.50 <= price_val <= 1500.0):
                                continue
                            extracted.append((
                                item_match.group(1).upper(),
                                clean_row[1].upper() if len(clean_row) > 1 else item_match.group(1).upper(),
                                clean_row[0] if len(clean_row) > 0 else "GRAINGER MRO",
                                desc,
                                round(price_val, 2),
                                page_idx + 1,
                            ))

                # 2. Fallback to freeform line scanning
                if not tables:
                    for line in text.split("\n"):
                        line_clean = clean_title(line)
                        item_match = item_pat.search(line_clean)
                        price_match = price_pat.search(line_clean)
                        if item_match and price_match:
                            desc = line_clean[:180]
                            if HEAVY_REGEX.search(desc):
                                continue
                            price_val = float(price_match.group(1).replace(",", ""))
                            if not (0.50 <= price_val <= 1500.0):
                                continue
                            item_num = item_match.group(1).upper()
                            extracted.append((
                                item_num,
                                item_num,
                                "GRAINGER MRO",
                                desc,
                                round(price_val, 2),
                                page_idx + 1,
                            ))
    except Exception as e:
        logger.warning("Error on pages %d-%d: %s", start_page, end_page, e)

    return extracted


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
        mpn = str(r.get("mpn") or r.get("sku") or "").strip().upper()
        if not mpn:
            continue
        gtin14 = f"MPN:{mpn}"
        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, '', ?, ?, ?, 1, ?, '', 0, 0, ?, ?)
        """, (
            VENDOR_NAME,
            gtin14,
            mpn,
            clean_title(r.get("title"))[:180],
            round(float(r["wholesale_cost"]), 4),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse Grainger PDF Catalog (v3.7)")
    parser.add_argument("--input", required=True, help="Path to PDF")
    parser.add_argument("--workers", type=int, default=4, help="Worker count")
    parser.add_argument("--chunk_size", type=int, default=100, help="Pages per chunk")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Estimated inbound freight per unit")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only parse/enqueue (skip matcher & sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run daemon and sheet backlog push")
    args = parser.parse_args()

    pdf_file = Path(args.input)
    if not pdf_file.exists():
        logger.error("Error: File '%s' not found.", pdf_file)
        sys.exit(1)

    init_db()
    blocked = load_blocked_brands()

    with pdfplumber.open(str(pdf_file)) as pdf:
        total_pages = len(pdf.pages)
    logger.info("Loaded '%s' with %d total pages.", pdf_file.name, total_pages)

    chunks = [
        (str(pdf_file), start, start + args.chunk_size)
        for start in range(0, total_pages, args.chunk_size)
    ]

    logger.info("Dispatching %d chunks across %d workers...", len(chunks), args.workers)
    total_cached = 0
    with Pool(processes=args.workers) as pool:
        for result in pool.imap_unordered(parse_page_chunk, chunks):
            if result:
                with sqlite3.connect(CACHE_DB_PATH, timeout=60.0) as conn:
                    conn.execute("PRAGMA journal_mode = WAL")
                    conn.executemany("""
                        INSERT OR IGNORE INTO grainger_items
                        (item_number, mpn, brand, description, wholesale_cost, page_num)
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, result)
                total_cached += len(result)
                logger.info("Cached batch: +%d items (Running Total: %d)", len(result), total_cached)

    with sqlite3.connect(CACHE_DB_PATH, timeout=60.0) as conn:
        df = pd.read_sql_query("SELECT * FROM grainger_items", conn)

    if df.empty:
        logger.warning("Warning: No records extracted from PDF.")
        return

    # Secondary heavy-item enforcement
    heavy_mask = df["description"].str.contains(HEAVY_REGEX, na=False)
    df = df[~heavy_mask].copy()

    # Ingest hygiene & IP blocklist filter
    df["title"] = df["description"].map(clean_title)
    df["brand"] = df["brand"].map(norm_brand)
    keep_mask = [not is_blocked(b, t, blocked) for b, t in zip(df["brand"], df["title"])]
    df = df[keep_mask].copy()

    if df.empty:
        logger.warning("No IP-clean, <45 lb records remained after filtering.")
        return

    # Standardize to v3.7 canonical schema
    df["vendor"] = VENDOR_NAME
    df["sku"] = df["item_number"].astype(str).str.strip().str.upper()
    df["mpn"] = df["mpn"].astype(str).str.strip().str.upper()
    df.loc[df["mpn"] == "", "mpn"] = df["sku"]
    df["mpn_clean"] = df["mpn"].str.replace(r"[^A-Z0-9]", "", regex=True)
    df["clean_mpn"] = df["mpn_clean"]
    df["root_mpn"] = df["sku"]
    df["upc"] = ""
    df["upc_gtin14"] = ""
    df["gtin14"] = ""
    df["order_method"] = "ORDER_BY_MPN"
    df["wholesale_cost"] = (df["wholesale_cost"].astype(float) + args.inbound_per_unit).round(2)
    df["unit_cost"] = df["wholesale_cost"]
    df["case_cost"] = df["wholesale_cost"]
    df["uom"] = "EA"
    df["pack_qty"] = 1
    df["case_qty"] = 1
    df["in_stock"] = "YES"
    df["direct_url"] = df["sku"].map(lambda s: f"https://www.grainger.com/product/{urllib.parse.quote_plus(s)}")
    df["notes"] = "[ORDER BY MPN] [GRAINGER: RESTOCK-ONLY]"

    df.to_csv(OUT_CSV, index=False)
    shutil.copy2(OUT_CSV, INDEXED_CSV)
    df.to_csv(NORM_CSV, index=False)
    try:
        df.to_parquet(NORM_PQ, index=False)
    except Exception:
        pass

    enq = enqueue_to_sqlite(df.to_dict(orient="records"))
    logger.info(
        "Exported %d clean Grainger SKUs -> %s, %s, & %s (enqueued %d into SQLite queue).",
        len(df), OUT_CSV, INDEXED_CSV, NORM_PQ, enq,
    )

    if args.run_pipeline and not args.skip_pipeline and len(df) > 0:
        for cmd in (
            [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
            [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
        ):
            if Path(cmd[1]).exists():
                subprocess.run(cmd, check=False)


if __name__ == "__main__":
    main()
