#!/usr/bin/env python3
"""
tools/catalog_normalizer.py (v7.5 — Canonical Stems + 13->12 EAN->UPC + Title Hygiene + Excluded Vendor Guard)
----------------------------------------------------------------------------------------------------------------
Universal Multi-Tab Distributor & Manufacturer Catalog Normalizer:
- Reads ALL tabs of multi-sheet .xlsx / .xls workbooks (plus .csv / .tsv / .parquet).
- Auto-detects header rows (up to row 30) across messy distributor price lists.
- Prioritizes wholesale/net cost columns over list/retail price, maps all SKU/MPN/item_code
  aliases cleanly into `mpn` and `mpn_clean`, extracts 12-14 digit UPCs from both dedicated
  columns and product titles/SKUs, and outputs `<canonical_stem>_normalized.parquet` and `.csv`.

Upgrades in v7.5:
- Enforces `CANONICAL_STEM_MAP` so short-name aliases (`atlantic`, `jb`, `global`, `lollicup`, `motion`)
  never create duplicate `*_normalized.parquet` files in `indexed/`.
- Adds `clean_title()` (`html.unescape()` + shipping-warning strip) and `13->12` leading-zero EAN->UPC
  normalization inside `normalize_gtin14()`.
- Adds `clean_mpn` alias column and `order_method` (`HAS_UPC` / `ORDER_BY_MPN` / `BCI_MISSING_UPC`)
  for full compatibility with `auto_cross_catalog_matcher_daemon.py` v3.11 and `scrape_template.py` v3.10.
- Blocks permanently excluded vendors (`ZORO`, `MIDLAND`) from being normalized into `indexed/`.
"""

import html
import logging
import re
import sys
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CatalogNormalizer: %(message)s",
)
logger = logging.getLogger("CatalogNormalizer")

EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND")
UPC_REQUIRED_VENDORS: Set[str] = {"BCI"}

CANONICAL_STEM_MAP: Dict[str, str] = {
    "atlantic": "atlantic_spice",
    "jb": "jb_tools",
    "global": "global_industrial",
    "lollicup": "lollicupstore",
    "motion": "motion_industries",
}

COLUMN_ALIASES = {
    "mpn": [
        "mpn", "mpn_clean", "clean_mpn", "mfg part", "mfg part #", "mfg part number",
        "manufacturer part", "manufacturer part number", "part #", "part number", "part no",
        "part_no", "item #", "item number", "item no", "item_no", "item", "item_code",
        "sku", "vendor sku", "distributor sku", "model", "model #", "model number",
        "catalog #", "catalog no", "product code", "material", "material number", "article",
    ],
    "upc": [
        "upc", "upc_gtin14", "gtin14", "gtin-14", "gtin", "upc code", "upc #", "upc-a",
        "upc_a", "ean", "ean-13", "ean13", "barcode", "upc/ean", "upc / ean", "item upc",
        "unit upc", "each upc", "sell upc", "case upc",
    ],
    "title": [
        "title", "description", "item description", "product description",
        "product name", "item name", "name", "short description", "long description",
        "desc", "detail", "product",
    ],
    "brand": [
        "brand", "brand name", "manufacturer", "mfg", "mfg name", "manufacturer name",
        "vendor", "line", "product line", "make", "supplier",
    ],
    "unit_cost": [
        "unit cost", "unit_cost", "wholesale cost", "wholesale_cost", "wholesale price",
        "promo_unit_cost", "net cost", "net price", "your cost", "dealer cost", "dealer price",
        "distributor cost", "contract price", "each price", "unit price", "cost",
        "sale price", "promo price", "price", "wholesale", "sell price", "jobber", "list price",
    ],
    "pack_qty": [
        "pack", "pack qty", "pack_qty", "pack size", "case qty", "case_qty", "case pack",
        "qty per pack", "uom qty", "sell qty", "min qty", "moq", "unit qty", "std pack", "box qty",
    ],
    "uom": [
        "uom", "unit of measure", "unit", "selling unit", "order unit", "pkg",
    ],
    "in_stock": [
        "stock", "in stock", "in_stock", "qty available", "available", "avail", "inventory",
        "on hand", "status", "availability", "stock status",
    ],
    "direct_url": [
        "url", "link", "product url", "item url", "direct url", "direct_url", "source_url", "web link", "href",
    ],
}

SKIP_TAB_KEYWORDS = (
    "instruction", "readme", "read me", "cover", "terms", "table of contents",
    "toc", "legend", "notes", "summary", "index", "guide", "contact",
)


def clean_title(raw_val) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return ""
    t = html.unescape(str(raw_val))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def normalize_gtin14(raw_val) -> str:
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return ""
    s = str(raw_val).strip()
    if not s or s.lower() in ("nan", "none", "n/a", "null", "0"):
        return ""
    if "e+" in s.lower():
        try:
            s = f"{int(float(s))}"
        except Exception:
            pass
    if s.endswith(".0"):
        s = s[:-2]
    digits = re.sub(r"\D", "", s)
    if len(digits) < 8 or len(digits) > 14 or len(set(digits)) == 1:
        return ""
    if len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits.zfill(14)


def extract_embedded_gtin14(text: str) -> str:
    if not text:
        return ""
    for m in re.findall(r"\b\d{12,14}\b", str(text)):
        g = normalize_gtin14(m)
        if g:
            return g
    return ""


def clean_mpn(raw_val) -> str:
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return ""
    s = str(raw_val).strip().upper()
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    if not s or s in ("NAN", "NONE", "N/A", "NULL", "TBD"):
        return ""
    return re.sub(r"[^A-Z0-9]", "", s)


def parse_price(raw_val) -> float:
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return 0.0
    s = str(raw_val).strip()
    if not s:
        return 0.0
    s = re.sub(r"[^0-9.\-]", "", s)
    try:
        val = float(s)
        return round(val, 4) if val > 0 else 0.0
    except Exception:
        return 0.0


def parse_pack_qty(raw_pack, raw_uom="", title: str = "") -> int:
    for val in (raw_pack, raw_uom):
        if val is None or (isinstance(val, float) and pd.isna(val)):
            continue
        s = str(val).strip().upper()
        if not s or s in ("EA", "EACH", "PC", "PCS", "UNIT", "1", "1.0"):
            continue
        m = re.search(r"(\d+)", s)
        if m:
            q = int(m.group(1))
            if 1 <= q <= 500:
                return q
    if title:
        m = re.search(r"(?:pack\s*of|case\s*of|box\s*of)\s*(\d+)|(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs)\b", title, re.I)
        if m:
            q = int(m.group(1) or m.group(2) or 1)
            if 2 <= q <= 500:
                return q
    return 1


def _score_header_row(row_values: List[str]) -> int:
    score = 0
    matched_fields = set()
    for cell in row_values:
        c = re.sub(r"\s+", " ", str(cell or "").strip().lower())
        if not c or len(c) > 45:
            continue
        for field, aliases in COLUMN_ALIASES.items():
            if c in aliases:
                if field not in matched_fields:
                    matched_fields.add(field)
                    score += 3 if field in ("mpn", "upc", "unit_cost", "title") else 2
    return score


def _detect_header_and_map(df_raw: pd.DataFrame) -> Optional[pd.DataFrame]:
    if df_raw is None or df_raw.empty:
        return None

    best_row_idx = -1
    best_score = 0
    max_scan = min(30, len(df_raw))

    for idx in range(max_scan):
        row_vals = [str(x) if not pd.isna(x) else "" for x in df_raw.iloc[idx].tolist()]
        sc = _score_header_row(row_vals)
        if sc > best_score:
            best_score = sc
            best_row_idx = idx

    if best_row_idx < 0 or best_score < 5:
        return None

    headers = [str(x).strip() if not pd.isna(x) else f"col_{i}" for i, x in enumerate(df_raw.iloc[best_row_idx].tolist())]
    df = df_raw.iloc[best_row_idx + 1:].copy()
    df.columns = headers
    df = df.dropna(how="all")
    return df


def _map_columns(df: pd.DataFrame) -> Dict[str, str]:
    col_map: Dict[str, str] = {}
    lower_cols = {re.sub(r"\s+", " ", str(c).strip().lower()): c for c in df.columns}

    for field, aliases in COLUMN_ALIASES.items():
        for alias in aliases:
            if alias in lower_cols:
                col_map[field] = lower_cols[alias]
                break
        if field not in col_map:
            for lc, orig_col in lower_cols.items():
                if any(alias in lc for alias in aliases if len(alias) >= 4):
                    col_map[field] = orig_col
                    break
    return col_map


def _normalize_dataframe(df_raw: pd.DataFrame, vendor_name: str, tab_name: str = "") -> pd.DataFrame:
    df = _detect_header_and_map(df_raw)
    if df is None or df.empty:
        return pd.DataFrame()

    col_map = _map_columns(df)
    if "unit_cost" not in col_map and "mpn" not in col_map and "upc" not in col_map:
        return pd.DataFrame()

    records = []
    for _, row in df.iterrows():
        raw_mpn = row[col_map["mpn"]] if "mpn" in col_map else ""
        raw_upc = row[col_map["upc"]] if "upc" in col_map else ""
        raw_title = row[col_map["title"]] if "title" in col_map else ""
        raw_brand = row[col_map["brand"]] if "brand" in col_map else ""
        raw_cost = row[col_map["unit_cost"]] if "unit_cost" in col_map else 0.0
        raw_pack = row[col_map["pack_qty"]] if "pack_qty" in col_map else 1
        raw_uom = row[col_map["uom"]] if "uom" in col_map else ""
        raw_stock = row[col_map["in_stock"]] if "in_stock" in col_map else "YES"
        raw_url = row[col_map["direct_url"]] if "direct_url" in col_map else ""

        title = clean_title(raw_title)
        mpn_raw_str = str(raw_mpn).strip() if not pd.isna(raw_mpn) else ""
        if mpn_raw_str.endswith(".0") and mpn_raw_str[:-2].isdigit():
            mpn_raw_str = mpn_raw_str[:-2]
        mpn_clean = clean_mpn(mpn_raw_str)
        gtin14 = normalize_gtin14(raw_upc) or extract_embedded_gtin14(mpn_raw_str) or extract_embedded_gtin14(title)
        unit_cost = parse_price(raw_cost)

        if unit_cost <= 0.01:
            continue
        if not mpn_clean and not gtin14 and len(title) < 6:
            continue

        brand = str(raw_brand).strip() if not pd.isna(raw_brand) else vendor_name
        if not brand or brand.lower() in ("nan", "none", "n/a"):
            brand = vendor_name

        pack_qty = parse_pack_qty(raw_pack, raw_uom, title=title)
        stock_str = str(raw_stock).strip().upper() if not pd.isna(raw_stock) else "YES"
        in_stock = "NO" if any(k in stock_str for k in ("OUT", "BACKORDER", "DISCONT", "NO")) else "YES"
        direct_url = str(raw_url).strip() if not pd.isna(raw_url) and str(raw_url).startswith("http") else ""

        if gtin14:
            order_method = "HAS_UPC"
        elif vendor_name in UPC_REQUIRED_VENDORS:
            order_method = "BCI_MISSING_UPC"
        else:
            order_method = "ORDER_BY_MPN"

        records.append({
            "vendor": vendor_name,
            "brand": brand,
            "mpn": mpn_raw_str or mpn_clean,
            "mpn_clean": mpn_clean,
            "clean_mpn": mpn_clean,
            "upc_gtin14": gtin14,
            "order_method": order_method,
            "title": title,
            "unit_cost": unit_cost,
            "pack_qty": pack_qty,
            "uom": str(raw_uom).strip() if not pd.isna(raw_uom) else "EA",
            "in_stock": in_stock,
            "direct_url": direct_url,
            "source_tab": tab_name,
        })

    if not records:
        return pd.DataFrame()
    return pd.DataFrame(records)


def normalize_catalog(input_path: Path, output_dir: Path, vendor_override: str = "") -> Optional[Path]:
    input_path = Path(input_path)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    if not input_path.exists():
        logger.error(f"Input catalog does not exist: {input_path}")
        return None

    vendor_name = (vendor_override or input_path.stem.split("_")[0]).strip().upper()
    if any(ex in vendor_name for ex in EXCLUDED_VENDORS):
        logger.info(f"Skipping excluded vendor {vendor_name} ({input_path.name}).")
        return None

    raw_slug = re.sub(r"[^a-z0-9]+", "_", vendor_name.lower()).strip("_") or "catalog"
    slug = CANONICAL_STEM_MAP.get(raw_slug, raw_slug)

    frames: List[pd.DataFrame] = []
    suffix = input_path.suffix.lower()

    try:
        if suffix in (".xlsx", ".xls"):
            xls = pd.ExcelFile(input_path)
            logger.info(f"Inspecting {len(xls.sheet_names)} tab(s) in {input_path.name}: {xls.sheet_names}")
            for sheet_name in xls.sheet_names:
                if any(skip in sheet_name.lower() for skip in SKIP_TAB_KEYWORDS):
                    continue
                df_raw = pd.read_excel(xls, sheet_name=sheet_name, header=None, dtype=str)
                norm_df = _normalize_dataframe(df_raw, vendor_name=vendor_name, tab_name=sheet_name)
                if not norm_df.empty:
                    logger.info(f"  Tab '{sheet_name}': extracted {len(norm_df)} valid rows")
                    frames.append(norm_df)
        elif suffix in (".csv", ".tsv"):
            sep = "\t" if suffix == ".tsv" else ","
            df_raw = pd.read_csv(input_path, sep=sep, header=None, dtype=str, on_bad_lines="skip")
            norm_df = _normalize_dataframe(df_raw, vendor_name=vendor_name, tab_name="CSV")
            if not norm_df.empty:
                frames.append(norm_df)
        elif suffix == ".parquet":
            df_in = pd.read_parquet(input_path)
            raw_with_hdr = pd.concat([pd.DataFrame([list(df_in.columns)], columns=df_in.columns), df_in.astype(str)], ignore_index=True)
            norm_df = _normalize_dataframe(raw_with_hdr, vendor_name=vendor_name, tab_name="PARQUET")
            if not norm_df.empty:
                frames.append(norm_df)
        else:
            logger.warning(f"Unsupported catalog file format: {input_path.name}")
            return None
    except Exception as e:
        logger.error(f"Error parsing {input_path.name}: {e}")
        return None

    if not frames:
        logger.warning(f"No valid product rows extracted from {input_path.name}")
        return None

    combined = pd.concat(frames, ignore_index=True)
    combined = combined.sort_values(by=["unit_cost"], ascending=True)
    combined = combined.drop_duplicates(subset=["vendor", "mpn_clean", "upc_gtin14", "title", "pack_qty"], keep="first")

    out_parquet = output_dir / f"{slug}_normalized.parquet"
    out_csv = output_dir / f"{slug}_normalized.csv"

    try:
        combined.to_parquet(out_parquet, index=False)
    except Exception as pq_err:
        logger.warning(f"Parquet write fallback ({pq_err}); writing CSV only.")
        out_parquet = out_csv

    combined.to_csv(out_csv, index=False)
    logger.info(f"Normalized {len(combined)} unique SKUs for {vendor_name} -> {out_parquet.name}")
    return out_parquet


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python3 tools/catalog_normalizer.py <input_file> <output_dir> [vendor_override]")
        sys.exit(1)
    in_f = Path(sys.argv[1])
    out_d = Path(sys.argv[2])
    v_over = sys.argv[3] if len(sys.argv) >= 4 else ""
    res = normalize_catalog(in_f, out_d, vendor_override=v_over)
    sys.exit(0 if res else 1)
