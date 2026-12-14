#!/usr/bin/env python3
"""
tools/ingest_affirma_catalog.py (v3.0 — Direct URLs + DB Queue + Full 2026 Blocklist + Indexed Sync)
-----------------------------------------------------------------------------------------------------
Fetches the latest Affirma Distributors Stock Sheet directly from Google Sheets CSV export,
normalizes UPCs, OEM MPNs, brands, wholesale prices, MOQs, direct Affirma search URLs, and Amazon ASINs,
applies Affirma's volume discount tiers plus their $1.00/unit direct FBA prep & ship fee:
- $3,000+  -> 3% off + $1.00/unit FBA prep/ship
- $5,000+  -> 4% off + $1.00/unit FBA prep/ship
- $10,000+ -> 5% off + $1.00/unit FBA prep/ship
- $15,000+ -> 7% off + $1.00/unit FBA prep/ship
- $20,000+ -> 9% off + $1.00/unit FBA prep/ship
Filters restricted brands via NFD-normalized 2026.12.13 data/ip_blocklist.json, writes both
  data/catalogs/wholesale_catalogs/incoming/Affirma_Catalog.csv and indexed/Affirma_Catalog.csv,
registers SKUs into SQLite `catalog_ingest_queue`, and runs `catalog_normalizer.py`.
"""

import argparse
import csv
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

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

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
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"

AFFIRMA_SHEET_ID = os.getenv("AFFIRMA_SHEET_ID", "1S8apOisvpG0Zl05iqH54uYIBskSQoUF9qdUb_tXje7U").strip()
AFFIRMA_GID = os.getenv("AFFIRMA_GID", "0").strip()
EXPORT_URL = f"https://docs.google.com/spreadsheets/d/{AFFIRMA_SHEET_ID}/export?format=csv&gid={AFFIRMA_GID}"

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
    format="%(asctime)s [%(levelname)s] AffirmaIngest: %(message)s"
)
logger = logging.getLogger("AffirmaIngest")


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
    b = norm_upper(brand)
    if not b or len(b) < 2:
        return False
    if b in blocked_brands:
        return True
    for restricted in blocked_brands:
        if len(restricted) >= 5 and (b == restricted or b.startswith(restricted + " ") or (" " + restricted) in b):
            return True
    return False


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
    for r in records:
        raw_upc = str(r.get("upc_raw") or "").strip()
        mpn = str(r.get("clean_mpn") or "").strip().upper()
        gtin14 = raw_upc.zfill(14) if len(raw_upc) in (12, 13, 14) else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
        """, (
            "AFFIRMA",
            gtin14,
            raw_upc,
            mpn,
            str(r.get("title") or "").strip()[:180],
            round(float(r["unit_cost"]), 4),
            1,
            str(r.get("direct_url") or "").strip(),
            str(r.get("asin") or "").strip().upper(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def main() -> None:
    parser = argparse.ArgumentParser(description="Affirma Distributors Stock Sheet Ingestor v3.0")
    parser.add_argument("--run-upc-hunter", action="store_true", help="Chain multipack_reverse_upc_hunter.py --vendors Affirma")
    args = parser.parse_args()

    blocked_brands = load_blocked_brands()
    logger.info(f"Loaded {len(blocked_brands)} restricted brands into Affirma ingest IP filter.")
    logger.info("Fetching Affirma Distributors Stock Sheet from Google Sheets...")

    resp = requests.get(EXPORT_URL, timeout=45)
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace")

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
        title = get_col(row, "Item Name")
        base_price = parse_price(get_col(row, "Wholesale Price"))
        if not title or base_price <= 0.05:
            continue

        brand = infer_brand(title)
        if is_brand_restricted(brand, blocked_brands):
            skipped_ip += 1
            continue

        upc_digits = re.sub(r"\D", "", get_col(row, "UPC"))
        if len(upc_digits) == 11:
            upc_digits = "0" + upc_digits
        upc_raw = upc_digits if 12 <= len(upc_digits) <= 14 else ""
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
            "vendor": "AFFIRMA",
            "brand": norm_upper(brand),
            "mpn": clean_mpn,
            "clean_mpn": clean_mpn,
            "root_mpn": clean_mpn,
            "gtin14": gtin14,
            "upc": upc_raw,
            "upc_raw": upc_raw,
            "asin": asin,
            "title": title,
            "unit_cost": landed_unit_cost,
            "wholesale_cost": landed_unit_cost,
            "raw_cost": base_price,
            "uom": "EA",
            "pack_qty": 1,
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

    fieldnames = [
        "vendor", "brand", "mpn", "clean_mpn", "root_mpn", "gtin14", "upc", "upc_raw", "asin",
        "title", "unit_cost", "wholesale_cost", "raw_cost", "uom", "pack_qty", "moq", "moq_order_total",
        "applied_moq_discount", "cost_tier_3k", "cost_tier_5k", "cost_tier_10k",
        "cost_tier_15k", "cost_tier_20k", "fba_handled", "fba_prep_fee_per_unit",
        "category", "offers", "direct_url"
    ]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(out_rows)

    shutil.copy2(OUTPUT_CSV, INDEXED_CSV)
    enq = enqueue_to_sqlite(out_rows)

    logger.info(
        f"Saved {len(out_rows)} open-brand Affirma SKUs to {OUTPUT_CSV} & {INDEXED_CSV} "
        f"(enqueued {enq:,} into SQLite queue | filtered {skipped_ip} restricted-brand rows)."
    )

    norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
    if norm_script.exists() and out_rows:
        subprocess.run(
            [sys.executable, str(norm_script), str(OUTPUT_CSV), str(INDEXED_DIR), "AFFIRMA"],
            check=False,
        )

    if args.run_upc_hunter and out_rows:
        hunter_script = ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"
        if hunter_script.exists():
            subprocess.run([sys.executable, str(hunter_script), "--vendors", "Affirma"], check=False)


if __name__ == "__main__":
    main()
