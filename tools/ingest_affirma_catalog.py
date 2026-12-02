#!/usr/bin/env python3
"""
tools/ingest_affirma_catalog.py
-------------------------------
Fetches the latest Affirma Distributors Stock Sheet directly from Google Sheets CSV export,
normalizes UPCs, OEM MPNs, brands, wholesale prices, MOQs, and Amazon ASINs,
filters restricted brands via data/ip_blocklist.json, and writes:
  data/catalogs/wholesale_catalogs/incoming/Affirma_Catalog.csv

Auto-discovered weekly by tools/weekly_catalog_refresh.py and indexed automatically
by tools/auto_cross_catalog_matcher_daemon.py.
"""

import os
import re
import sys
import csv
import json
import logging
import unicodedata
from io import StringIO
from pathlib import Path
from typing import Dict, List, Optional, Set, Any

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_CSV = INCOMING_DIR / "Affirma_Catalog.csv"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"

AFFIRMA_SHEET_ID = os.getenv("AFFIRMA_SHEET_ID", "1S8apOisvpG0Zl05iqH54uYIBskSQoUF9qdUb_tXje7U").strip()
AFFIRMA_GID = os.getenv("AFFIRMA_GID", "0").strip()
EXPORT_URL = f"https://docs.google.com/spreadsheets/d/{AFFIRMA_SHEET_ID}/export?format=csv&gid={AFFIRMA_GID}"

KNOWN_BRANDS = [
    "Toyota", "Genuine Toyota", "Honda", "Honda Genuine", "AISIN", "GM Genuine Parts",
    "ACDelco", "Mopar", "Motorcraft", "Ford", "Nissan", "Subaru", "BMW", "Bosch",
    "Denso", "NGK", "Bilstein", "KYB", "Moog", "Timken", "Gates", "Dayco",
    "TAMASHII NATIONS", "Bandai Spirits", "Bandai", "Hasbro", "Transformers",
    "NECA", "McFarlane Toys", "Mattel", "LEGO", "Funko", "Hot Wheels",
    "Graco", "DeWalt", "Milwaukee", "Makita", "Bosch", "Klein Tools",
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
    s = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"\s+", " ", s).upper().strip()


def clean_alnum(text: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", norm_upper(text))


def load_blocked_brands() -> Set[str]:
    if not PRIMARY_IP_FILE.exists():
        return set()
    try:
        raw = json.loads(PRIMARY_IP_FILE.read_text(encoding="utf-8"))
        items = raw if isinstance(raw, list) else raw.get("blocked_brands", raw.get("brands", []))
        return {norm_upper(b) for b in items if b}
    except Exception as exc:
        logger.warning(f"Failed loading IP blocklist: {exc}")
        return set()


def is_brand_restricted(brand: str, blocked_brands: Set[str]) -> bool:
    b = norm_upper(brand)
    if not b or len(b) < 2:
        return False
    if b in blocked_brands:
        return True
    for restricted in blocked_brands:
        if len(restricted) >= 5 and (b.startswith(restricted + " ") or (" " + restricted) in b):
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


def main():
    blocked_brands = load_blocked_brands()
    logger.info(f"Loaded {len(blocked_brands)} restricted brands into Affirma ingest IP filter.")
    logger.info(f"Fetching Affirma Distributors Stock Sheet from Google Sheets...")

    resp = requests.get(EXPORT_URL, timeout=45)
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace")

    reader = csv.reader(StringIO(text))
    all_rows = list(reader)

    # Locate the actual header row (row 2 in sheet, skipping merged title banner in row 1)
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
        price = parse_price(get_col(row, "Wholesale Price"))
        if not title or price <= 0.05:
            continue

        brand = infer_brand(title)
        if is_brand_restricted(brand, blocked_brands):
            skipped_ip += 1
            continue

        upc_digits = re.sub(r"\D", "", get_col(row, "UPC"))
        upc_raw = upc_digits if 8 <= len(upc_digits) <= 14 else ""
        gtin14 = upc_raw.zfill(14) if upc_raw else ""

        clean_mpn = extract_mpn(title, sku)
        moq_raw = re.sub(r"\D", "", get_col(row, "MOQ"))
        moq = int(moq_raw) if moq_raw else 1

        amz_link = get_col(row, "Amazon links")
        asin_match = ASIN_RE.search(amz_link)
        asin = asin_match.group(1).upper() if asin_match else ""

        out_rows.append({
            "vendor": "AFFIRMA",
            "brand": brand,
            "clean_mpn": clean_mpn,
            "root_mpn": clean_mpn,
            "gtin14": gtin14,
            "upc_raw": upc_raw,
            "asin": asin,
            "title": title,
            "unit_cost": price,
            "raw_cost": price,
            "uom": "EA",
            "pack_qty": 1,
            "moq": moq,
            "category": get_col(row, "Product Category"),
            "offers": get_col(row, "Offers"),
        })

    fieldnames = [
        "vendor", "brand", "clean_mpn", "root_mpn", "gtin14", "upc_raw", "asin",
        "title", "unit_cost", "raw_cost", "uom", "pack_qty", "moq", "category", "offers"
    ]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(out_rows)

    logger.info(
        f"Saved {len(out_rows)} open-brand Affirma SKUs to {OUTPUT_CSV} "
        f"(filtered {skipped_ip} restricted-brand rows)."
    )


if __name__ == "__main__":
    main()
