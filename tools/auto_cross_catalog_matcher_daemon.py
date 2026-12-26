#!/usr/bin/env python3
"""
tools/auto_cross_catalog_matcher_daemon.py (v3.8 — Preventive COGS/Pack Guard + Direct ASIN Index + Keepa Priority Lock)
---------------------------------------------------------------------------------------------------------------------------
Universal Cross-Catalog Matcher & Keepa Hydration Daemon:
- Dynamically loads normalized distributor catalogs from data/catalogs/wholesale_catalogs/indexed/
  (*.parquet / *.csv), skipping Zoro, Midland Metal, and older short-name duplicate Parquet files.
- Builds a direct `asin_index` for catalogs carrying Amazon ASINs (e.g., `clearbrand_normalized.parquet`
  where `mpn_clean` holds `B0...` ASINs). Match priority: `EXACT_ASIN` -> `EXACT_UPC` -> `BRAND_MPN`.
- Preventive Ingest Guard (`validate_and_normalize_deal`):
  - Auto-adjusts obvious multipack titles when COGS/BB < 15% if `cost * pack_qty` lands cleanly
    in 15% <= COGS/BB <= 75% with net_profit >= $2.50.
  - Hard-rejects corrupt/placeholder pricing and unresolved sub-15% or >75% COGS directly to
    `REJECTED_BAD_COGS` at ingest time (preventing quarantine backlog buildup).
- Policy split:
  - BCI: requires valid UPC/GTIN + valid COGS to promote to ACTIVE (otherwise QUARANTINED_MISSING_UPC).
  - All other distributors: UPC is a BONUS (`[HAS UPC]`), NOT a requirement — rows pass via ASIN/MPN/SKU.
- Hydrates staged `NEEDS_KEEPA_HYDRATION` rows in batches of 100 via Keepa API with clean 429 early-exit.
- Yields automatically before spending Keepa tokens when `multipack_reverse_upc_hunter.py` holds
  `/tmp/keepa_catalog_priority.lock` (via `tools/keepa_priority.py`).
- Preserves all terminal/audit statuses on `ON CONFLICT(asin) DO UPDATE`.
"""

import argparse
import fcntl
import html
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd
import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

try:
    from dotenv import load_dotenv
    load_dotenv(ROOT_DIR / ".env")
except Exception:
    pass

from tools.keepa_priority import yield_if_catalog_priority

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))
MAX_VERIFIED_COGS_RATIO = float(os.getenv("MAX_VERIFIED_COGS_RATIO", "0.75"))

# Only these distributors require a valid UPC/GTIN to promote to ACTIVE
UPC_REQUIRED_VENDORS: Set[str] = {"BCI"}

ASIN_RE = re.compile(r"^B0[A-Z0-9]{8}$")

# STRONG = sellable-unit multipliers; safe to multiply a per-unit cost by.
PACK_PATTERNS = [
    r"\b(?:pack|bundle|lot|case)\s+of\s+(\d{1,4})\b",
    r"(?<![\d./])\b(\d{1,4})\s*-?\s*(?:packs?|pk)\b",
    r"\b(?:qty|quantity)\s*[:\-]?\s*(\d{1,4})\b",
]
# WEAK = may describe contents (100 count, 40 piece set). Never used to multiply.
WEAK_PACK_PATTERNS = [
    r"\b(?:set|box)\s+of\s+(\d{1,4})\b",
    r"(?<![\d./])\b(\d{1,4})\s*-?\s*(?:ct|count|pcs?|pieces?)\b",
    r"\b(\d{1,4})\s*(?:/|per\s+)(?:case|cs|box|bx|pack|pk)\b",
]
WORD_PACKS = {r"\btwin[\s-]?pack\b": 2, r"\btriple[\s-]?pack\b": 3}
MAX_PACK_QTY = 144

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CrossCatalogMatcher: %(message)s"
)
logger = logging.getLogger("CrossCatalogMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WHOLESALE_INDEXED = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
WHOLESALE_INDEXED.mkdir(parents=True, exist_ok=True)
LOCK_FILE = Path("/tmp/cross_catalog_matcher.lock")

VENDOR_ALIASES: Dict[str, str] = {
    "EEDISTRIBUTION": "EE DISTRIBUTION",
    "EE DISTRIBUTION": "EE DISTRIBUTION",
    "JB": "JB TOOLS",
    "JB TOOLS": "JB TOOLS",
    "FRONTIER": "FRONTIER CO-OP",
    "FRONTIER CO-OP": "FRONTIER CO-OP",
    "FRONTIER COOP": "FRONTIER CO-OP",
    "MARLO": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY SUPPLY": "MARLO BEAUTY SUPPLY",
    "MOTION": "MOTION INDUSTRIES",
    "MOTION INDUSTRIES": "MOTION INDUSTRIES",
    "GLOBAL": "GLOBAL INDUSTRIAL",
    "GLOBAL INDUSTRIAL": "GLOBAL INDUSTRIAL",
    "MSC": "MSC DIRECT",
    "MSC DIRECT": "MSC DIRECT",
    "ATLANTIC": "ATLANTIC SPICE",
    "ATLANTIC SPICE": "ATLANTIC SPICE",
    "LOLLICUP": "LOLLICUPSTORE",
    "LOLLICUPSTORE": "LOLLICUPSTORE",
    "PETEDGE": "PETEDGE",
    "IMPERIAL": "IMPERIAL DADE",
    "IMPERIAL DADE": "IMPERIAL DADE",
    "PRIME NATIONAL": "PRIME NATIONAL",
    "CLEARBRAND": "CLEARBRAND",
    "AFFIRMA": "AFFIRMA",
    "CONTARMARKET": "CONTARMARKET",
    "FASTENAL": "FASTENAL",
    "FERGUSON": "FERGUSON",
    "GRAINGER": "GRAINGER",
    "BCI": "BCI",
    "WAWAK": "WAWAK",
    "WEINERS": "WEINERS LTD",
    "WEINERSLTD": "WEINERS LTD",
    "WEINERS LTD": "WEINERS LTD",
}

EXCLUDED_VENDORS = ("ZORO", "MIDLAND")

DUPLICATE_STEM_PREFERENCES: Dict[str, str] = {
    "atlantic_normalized": "atlantic_spice_normalized",
    "jb_normalized": "jb_tools_normalized",
    "global_normalized": "global_industrial_normalized",
    "lollicup_normalized": "lollicupstore_normalized",
    "motion_normalized": "motion_industries_normalized",
}

PRESERVED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "BLOCKED_IP_BRAND",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "BCI_RESTRICTED",
    "BCI_OOS_DISCONTINUED",
    "LOW_VELOCITY_PRUNED",
    "QUARANTINED_PACK_CHECK",
    "REJECTED_PACK_AMBIGUOUS",
    "QUARANTINED_MISSING_UPC",
    "MANUAL_REVIEW",
    "DISMISSED",
)

NOISE_MPN_TOKENS: Set[str] = {
    "PACK", "CASE", "COUNT", "SIZE", "INCH", "FEET", "OZ", "LB", "LBS",
    "10PK", "12PK", "24PK", "50PK", "100PK", "16OZ", "32OZ", "12OZ", "24OZ",
    "BLACK", "WHITE", "BLUE", "RED", "GREEN", "STEEL", "HEAVY", "DUTY",
}


def _pack_values(title: str, patterns: List[str]) -> Set[int]:
    found: Set[int] = set()
    for pat in patterns:
        for m in re.finditer(pat, title or "", re.I):
            val = int(m.group(1))
            if val >= 2:
                found.add(val)
    return found


def _strong_pack_values(title: str) -> Set[int]:
    found = _pack_values(title, PACK_PATTERNS)
    for pat, qty in WORD_PACKS.items():
        if re.search(pat, title or "", re.I):
            found.add(qty)
    return found


def extract_pack_count(title: str) -> int:
    """Sellable-unit multiplier; 1 if absent, conflicting, or out of range."""
    found = _strong_pack_values(title)
    if len(found) != 1:
        return 1
    qty = found.pop()
    return qty if qty <= MAX_PACK_QTY else 1


def has_pack_signal(title: str) -> bool:
    return bool(_strong_pack_values(title) or _pack_values(title, WEAK_PACK_PATTERNS))


def pack_already_applied(notes: str) -> int:
    """Multiplier already baked into a stored wholesale_cost, read from its notes."""
    m = re.search(r"(?:AUTO-PACK:\s*|->[^|]*\|\s*)(\d+)x \$", notes or "")
    return int(m.group(1)) if m else 1


def has_valid_upc(val: Optional[object]) -> bool:
    digits = re.sub(r"\D", "", str(val or ""))
    return len(digits) in (12, 13, 14) and len(set(digits)) > 1


def validate_and_normalize_deal(
    title: str,
    wholesale_cost: float,
    buy_box_price: float,
    upc: str = "",
    vendor: str = "",
    ref_pct: float = 0.15,
    fba_fee: float = 0.0,
    applied_pack: int = 1,
) -> Tuple[bool, float, str, str]:
    """
    COGS/Pack/UPC guard run BEFORE inserting or promoting deals.
    applied_pack: multiplier already included in wholesale_cost (never multiplied twice).
    Returns: (is_valid, adjusted_cost, status_override, note)
    """
    try:
        cost, bb = float(wholesale_cost), float(buy_box_price)
        ref_pct, fba_fee = float(ref_pct), float(fba_fee or 0.0)
    except (TypeError, ValueError):
        return False, 0.0, "REJECTED_BAD_COGS", "[GUARD: Non-numeric price]"

    if not cost > 0.05 or not bb >= 12.0 or cost in (9999.0, 9999.99, 99999.0):
        return False, cost, "REJECTED_BAD_COGS", "[GUARD: Corrupt/placeholder price or BB < $12]"

    if ref_pct > 1.0:
        ref_pct /= 100.0
    if not fba_fee > 0.50:
        fba_fee = round(min(7.50, max(3.68, bb * 0.18)), 2)

    adj_cost, note = cost, ""
    title_pack = extract_pack_count(title)
    strong = _strong_pack_values(title)

    # 1. Pack reconciliation
    if applied_pack > 1:
        if title_pack > 1 and title_pack != applied_pack:
            return False, cost, "REJECTED_PACK_AMBIGUOUS", f"[GUARD: Cost uses {applied_pack}x, title says {title_pack}x]"
    elif title_pack > 1:
        candidate = round(cost * title_pack, 2)
        if cost / bb < MIN_VERIFIED_COGS_RATIO:
            adj_cost = candidate
            note = f"[GUARD AUTO-PACK: {title_pack}x ${cost:.2f} = ${adj_cost:.2f}]"
        else:
            worst_net = bb * (1 - ref_pct) - fba_fee - candidate
            if candidate / bb > MAX_VERIFIED_COGS_RATIO or worst_net < MIN_VERIFIED_NET_PROFIT:
                return False, cost, "REJECTED_PACK_AMBIGUOUS", f"[GUARD: Unprofitable if ${cost:.2f} is per unit of {title_pack}]"
            note = f"[VERIFY: is ${cost:.2f} per unit or per {title_pack}-pack?]"
    elif len(strong) > 1:
        return False, cost, "REJECTED_PACK_AMBIGUOUS", f"[GUARD: Conflicting pack counts {sorted(strong)}]"

    # 2. COGS band
    ratio = adj_cost / bb
    if ratio < MIN_VERIFIED_COGS_RATIO:
        status = "REJECTED_PACK_AMBIGUOUS" if has_pack_signal(title) else "REJECTED_BAD_COGS"
        return False, adj_cost, status, f"[GUARD: Sub-15% COGS ({ratio:.1%})]"
    if ratio > MAX_VERIFIED_COGS_RATIO:
        return False, adj_cost, "REJECTED_BAD_COGS", f"[GUARD: High COGS ({ratio:.1%})] {note}".strip()

    # 3. Net profit floor
    net_profit = round(bb - (bb * ref_pct) - fba_fee - adj_cost, 2)
    if net_profit < MIN_VERIFIED_NET_PROFIT:
        return False, adj_cost, "REJECTED_BAD_COGS", f"[GUARD: Net profit ${net_profit:.2f} < ${MIN_VERIFIED_NET_PROFIT:.2f}] {note}".strip()

    # 4. Require valid UPC for BCI
    if str(vendor or "").upper() in UPC_REQUIRED_VENDORS and not has_valid_upc(upc):
        return False, adj_cost, "QUARANTINED_MISSING_UPC", "[GUARD: BCI missing UPC]"

    return True, adj_cost, "ACTIVE", note


def clean_title(text: object) -> str:
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def normalize_vendor_name(vendor: str) -> str:
    if not vendor:
        return ""
    v = str(vendor).strip()
    v_up = v.upper()
    if any(ex in v_up for ex in EXCLUDED_VENDORS):
        return ""
    if re.match(r"^GRAINGER\s*\(", v, re.I):
        return "GRAINGER"
    v_norm = re.sub(r"\s+", " ", v_up).strip()
    return VENDOR_ALIASES.get(v_norm, v_norm)


def normalize_gtin14(raw_val: Optional[object]) -> str:
    if raw_val is None:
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


def clean_token(raw_val: Optional[object]) -> str:
    if raw_val is None:
        return ""
    s = str(raw_val).strip().upper()
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    return re.sub(r"[^A-Z0-9]", "", s)


def extract_title_mpns(title: str) -> List[str]:
    out: List[str] = []
    for tok in re.findall(r"\b[A-Za-z0-9-]{4,22}\b", title or ""):
        c = clean_token(tok)
        if len(c) < 4 or c in NOISE_MPN_TOKENS:
            continue
        if any(ch.isdigit() for ch in c) and (any(ch.isalpha() for ch in c) or len(c) >= 6):
            if c not in out:
                out.append(c)
    return out


def ensure_schema_and_backfill(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS rejected_asins (
            asin TEXT PRIMARY KEY,
            reason TEXT,
            rejected_at TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS verified_deals (
            asin TEXT PRIMARY KEY,
            title TEXT,
            brand TEXT,
            vendor TEXT,
            wholesale_cost REAL,
            buy_box_price REAL,
            net_profit REAL,
            roi_pct REAL,
            roi_percent REAL,
            sales_rank INTEGER,
            monthly_velocity INTEGER,
            monthly_profit_pool REAL,
            notes TEXT,
            direct_url TEXT,
            upc TEXT,
            mpn TEXT,
            status TEXT DEFAULT 'ACTIVE',
            updated_at TEXT
        )
    """)
    for col_name, col_type in (
        ("roi_pct", "REAL"),
        ("roi_percent", "REAL"),
        ("sales_rank", "INTEGER"),
        ("monthly_velocity", "INTEGER"),
        ("monthly_profit_pool", "REAL"),
        ("direct_url", "TEXT"),
        ("upc", "TEXT"),
        ("mpn", "TEXT"),
        ("status", "TEXT DEFAULT 'ACTIVE'"),
        ("updated_at", "TEXT"),
        ("notes", "TEXT"),
    ):
        try:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")
        except sqlite3.OperationalError:
            pass

    for raw_v, canonical_v in VENDOR_ALIASES.items():
        cur.execute(
            "UPDATE verified_deals SET vendor = ? WHERE UPPER(TRIM(COALESCE(vendor, ''))) = ? AND vendor != ?",
            (canonical_v, raw_v, canonical_v),
        )

    conn.commit()


def load_all_indexed_catalogs() -> Tuple[Dict[str, List[dict]], Dict[str, List[dict]], Dict[str, List[dict]]]:
    asin_index: Dict[str, List[dict]] = {}
    upc_index: Dict[str, List[dict]] = {}
    mpn_index: Dict[str, List[dict]] = {}

    files_by_stem: Dict[str, Path] = {}
    for f in sorted(WHOLESALE_INDEXED.glob("*_normalized.*")):
        fn_low = f.name.lower()
        if any(ex.lower() in fn_low for ex in EXCLUDED_VENDORS):
            continue
        if f.suffix.lower() in (".parquet", ".csv"):
            stem = f.stem
            if stem not in files_by_stem or f.suffix.lower() == ".parquet":
                files_by_stem[stem] = f

    for old_stem, preferred_stem in DUPLICATE_STEM_PREFERENCES.items():
        if old_stem in files_by_stem and preferred_stem in files_by_stem:
            logger.info(f"Skipping duplicate catalog {files_by_stem[old_stem].name} (using {files_by_stem[preferred_stem].name}).")
            del files_by_stem[old_stem]

    total_skus = 0
    for stem, fpath in sorted(files_by_stem.items()):
        try:
            if fpath.suffix.lower() == ".parquet":
                df = pd.read_parquet(fpath)
            else:
                df = pd.read_csv(fpath, dtype=str, on_bad_lines="skip")
        except Exception as e:
            logger.warning(f"Skipping unreadable catalog {fpath.name}: {e}")
            continue

        if df is None or df.empty:
            continue

        file_skus = 0
        file_asins = 0
        for _, r in df.iterrows():
            raw_vendor = str(r.get("vendor") or stem.replace("_normalized", "")).strip()
            vendor = normalize_vendor_name(raw_vendor)
            if not vendor:
                continue

            cost = 0.0
            for c_col in ("unit_cost", "wholesale_cost", "promo_unit_cost", "cost", "price"):
                if c_col in r and r[c_col] is not None:
                    try:
                        v = float(str(r[c_col]).replace("$", "").replace(",", "").strip())
                        if v > 0.01:
                            cost = v
                            break
                    except Exception:
                        continue
            if cost <= 0.01:
                continue

            brand = str(r.get("brand") or vendor).strip()
            brand_clean = clean_token(brand)
            mpn_raw = str(r.get("mpn") or r.get("sku") or r.get("item_code") or "").strip()
            mpn_c = clean_token(r.get("mpn_clean") or r.get("clean_mpn") or mpn_raw)
            asin_col_val = clean_token(r.get("asin") or "")
            gtin14 = normalize_gtin14(r.get("upc_gtin14") or r.get("gtin14") or r.get("upc") or "")
            try:
                pack_qty = max(1, int(float(r.get("pack_qty") or r.get("case_qty") or 1)))
            except Exception:
                pack_qty = 1

            sku_rec = {
                "vendor": vendor,
                "brand": brand,
                "brand_clean": brand_clean,
                "mpn": mpn_raw or mpn_c,
                "mpn_clean": mpn_c,
                "gtin14": gtin14,
                "title": clean_title(r.get("title")),
                "unit_cost": round(cost, 4),
                "pack_qty": pack_qty,
                "in_stock": str(r.get("in_stock") or "YES").strip().upper(),
                "direct_url": str(r.get("direct_url") or r.get("source_url") or "").strip(),
            }

            direct_asin = ""
            if asin_col_val and ASIN_RE.match(asin_col_val):
                direct_asin = asin_col_val
            elif mpn_c and ASIN_RE.match(mpn_c):
                direct_asin = mpn_c
            if direct_asin:
                asin_index.setdefault(direct_asin, []).append(sku_rec)
                file_asins += 1

            if gtin14:
                upc_index.setdefault(gtin14, []).append(sku_rec)
            if mpn_c and len(mpn_c) >= 4 and not mpn_c.startswith("ASP") and not ASIN_RE.match(mpn_c):
                mpn_index.setdefault(mpn_c, []).append(sku_rec)
            file_skus += 1

        total_skus += file_skus
        extra = f" ({file_asins:,} direct ASINs)" if file_asins else ""
        logger.info(f"Loaded {file_skus:,} SKUs from {fpath.name}{extra}")

    logger.info(
        f"Catalog index ready: {total_skus:,} SKUs across {len(files_by_stem)} normalized catalogs "
        f"(direct ASINs={len(asin_index):,}, UPCs={len(upc_index):,}, MPNs={len(mpn_index):,})."
    )
    return asin_index, upc_index, mpn_index


def _brands_compatible(amz_brand: str, cat_brand: str, vendor: str) -> bool:
    ab = clean_token(amz_brand)
    cb = clean_token(cat_brand)
    vb = clean_token(vendor)
    if not ab or len(ab) < 2:
        return False
    if cb and cb != vb:
        return (ab in cb) or (cb in ab)
    return True


def _build_verification_notes(
    sku: dict,
    match_type: str,
    amz_pack: int,
    cat_pack: int,
    effective_unit_cost: float,
    bundle_cogs: float,
    net_profit: float,
    roi_pct: float,
    sales_rank: int,
    gating_status: str,
    unhydrated: bool = False,
) -> str:
    tags: List[str] = []
    vendor_up = str(sku.get("vendor") or "").upper()
    got_upc = has_valid_upc(sku.get("gtin14"))

    if match_type == "EXACT_ASIN":
        tags.append("[EXACT ASIN]")
    elif got_upc:
        tags.append("[HAS UPC]")
    elif vendor_up in UPC_REQUIRED_VENDORS:
        tags.append("[BCI: MISSING UPC - VERIFY BEFORE PO]")
    else:
        tags.append("[ORDER BY MPN]")

    if unhydrated:
        tags.append("[NEEDS KEEPA VELOCITY CHECK]")
    if amz_pack != cat_pack:
        tags.append(f"[VERIFY PACK SIZE: Amz {amz_pack}-pk vs Cat {cat_pack}-pk]")
    if match_type == "BRAND_MPN":
        tags.append("[VERIFY MPN / CROSS-REF]")
    if sku.get("in_stock") != "YES":
        tags.append("[VERIFY STOCK / MOQ]")
    if str(gating_status or "").upper() not in ("UNGATED", "APPROVED", "YES"):
        tags.append("[VERIFY GATING / LOA]")

    prefix = " ".join(tags) + " "
    sku_label = f"SKU #{sku['mpn']}" if sku.get("mpn") else (f"GTIN {sku['gtin14']}" if got_upc else "Catalog Match")
    if amz_pack >= 2 and cat_pack == 1:
        math_str = (
            f"MATCHED ({match_type}) -> {sku['vendor']} ({sku_label}) | "
            f"{amz_pack}x ${effective_unit_cost:.2f}/ea = ${bundle_cogs:.2f} bundle COGS "
            f"(${net_profit:.2f} net | {roi_pct:.1f}% ROI)"
        )
    else:
        math_str = (
            f"MATCHED ({match_type}) -> {sku['vendor']} ({sku_label}) | "
            f"COGS ${bundle_cogs:.2f} (${net_profit:.2f} net | {roi_pct:.1f}% ROI)"
        )
    if sales_rank <= 0 or sales_rank > 900000:
        math_str += " | [VERIFY BSR]"
    return (prefix + math_str).strip()


def _extract_keepa_price(stats: dict) -> float:
    if not isinstance(stats, dict):
        return 0.0
    curr = stats.get("current") or []
    avg90 = stats.get("avg90") or []
    candidates = []
    for arr in (curr, avg90):
        for idx in (18, 1, 0, 10):
            if isinstance(arr, list) and len(arr) > idx and isinstance(arr[idx], (int, float)) and arr[idx] > 0:
                candidates.append(round(arr[idx] / 100.0, 2))
                break
    return min(candidates) if candidates else 0.0


def hydrate_staged_keepa_leads(conn: sqlite3.Connection, max_asins: int = 300) -> int:
    keepa_key = os.getenv("KEEPA_API_KEY", "").strip()
    if not keepa_key:
        logger.info("KEEPA_API_KEY not set; skipping Keepa hydration pass.")
        return 0

    cur = conn.cursor()
    staged_rows = cur.execute("""
        SELECT asin, title, brand, vendor, wholesale_cost, notes, COALESCE(upc, '') AS upc
        FROM verified_deals
        WHERE status = 'NEEDS_KEEPA_HYDRATION'
          AND COALESCE(wholesale_cost, 0) > 0.05
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
        ORDER BY updated_at DESC
        LIMIT ?
    """, (int(max_asins),)).fetchall()

    if not staged_rows:
        return 0

    logger.info(f"Hydrating {len(staged_rows):,} NEEDS_KEEPA_HYDRATION leads via Keepa API...")
    by_asin = {str(r["asin"]).strip().upper(): dict(r) for r in staged_rows if r["asin"]}
    asins = list(by_asin.keys())
    promoted = 0
    quarantined = 0
    rejected_bad_cogs = 0
    pruned = 0
    consecutive_429 = 0
    now_iso = datetime.now(timezone.utc).isoformat()

    for i in range(0, len(asins), 100):
        yield_if_catalog_priority(logger)
        batch = asins[i : i + 100]
        try:
            resp = requests.get(
                "https://api.keepa.com/product",
                params={"key": keepa_key, "domain": 1, "asin": ",".join(batch), "stats": 90},
                timeout=90,
            )
            if resp.status_code == 429:
                consecutive_429 += 1
                logger.warning(f"Keepa hydration HTTP 429 ({consecutive_429}/2).")
                if consecutive_429 >= 2:
                    logger.info("Stopping hydration early to let Keepa token bucket refill.")
                    break
                time.sleep(15)
                continue
            if resp.status_code != 200:
                logger.warning(f"Keepa hydration HTTP {resp.status_code}; pausing batch.")
                time.sleep(10)
                continue
            consecutive_429 = 0
            data = resp.json()
            tokens_left = data.get("tokensLeft")
            products = data.get("products") or []
            seen_in_batch = set()

            for prod in products:
                asin = str(prod.get("asin") or "").strip().upper()
                if asin not in by_asin:
                    continue
                seen_in_batch.add(asin)
                rec = by_asin[asin]
                cogs = float(rec["wholesale_cost"] or 0.0)
                vendor_up = str(rec.get("vendor") or "").upper()
                stats = prod.get("stats") or {}

                bb = _extract_keepa_price(stats)
                curr = stats.get("current") or []
                bsr = int(curr[3]) if (isinstance(curr, list) and len(curr) > 3 and isinstance(curr[3], (int, float)) and curr[3] > 0) else 0
                d90 = int(stats.get("salesRankDrops90") or 0)
                msold = int(prod.get("monthlySold") or 0)
                vel = msold if msold > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)

                fba_offers = int(stats.get("offerCountFBA") or 0)
                fbm_offers = int(stats.get("offerCountFBM") or 0)
                total_sellers = max(2, fba_offers + fbm_offers)
                our_share = max(1, round(vel / float(total_sellers + 1)))

                fba_fees_obj = prod.get("fbaFees") or {}
                fba_fee = round(float(fba_fees_obj.get("pickAndPackFee") or 0) / 100.0, 2) if isinstance(fba_fees_obj, dict) else 0.0
                if fba_fee <= 0.50:
                    fba_fee = round(min(7.50, max(3.68, bb * 0.16)), 2) if bb > 0 else 4.25
                ref_pct = float(prod.get("referralFeePercent") or 15.0)
                if ref_pct > 1.0:
                    ref_pct /= 100.0

                title = clean_title(prod.get("title") or rec.get("title") or "")[:180]
                brand = str(prod.get("brand") or rec.get("brand") or "").strip()

                upc_val = str(rec.get("upc") or "").strip()
                if not has_valid_upc(upc_val):
                    k_upcs = prod.get("upcList") or []
                    if k_upcs:
                        upc_val = str(k_upcs[0]).strip()

                if bb < 12.0 or vel < int(MIN_VERIFIED_VELOCITY):
                    cur.execute(
                        "UPDATE verified_deals SET status = 'LOW_VELOCITY_PRUNED', buy_box_price = ?, sales_rank = ?, monthly_velocity = ?, updated_at = ? WHERE asin = ?",
                        (bb, bsr, vel, now_iso, asin),
                    )
                    pruned += 1
                    continue

                is_valid, adj_cogs, guard_status, guard_note = validate_and_normalize_deal(
                    title=title,
                    wholesale_cost=cogs,
                    buy_box_price=bb,
                    upc=upc_val,
                    vendor=vendor_up,
                    ref_pct=ref_pct,
                    fba_fee=fba_fee,
                    applied_pack=pack_already_applied(rec.get("notes")),
                )

                net_profit = round(bb - (bb * ref_pct) - fba_fee - adj_cogs, 2)
                roi_pct = round((net_profit / max(0.01, adj_cogs)) * 100.0, 2)
                monthly_pool = round(vel * net_profit, 2)
                your_pool = round(our_share * net_profit, 2)

                if not is_valid:
                    clean_notes = (f"{guard_note} " + str(rec.get("notes") or "")).strip()
                    cur.execute(
                        "UPDATE verified_deals SET status = ?, wholesale_cost = ?, buy_box_price = ?, net_profit = ?, roi_pct = ?, roi_percent = ?, sales_rank = ?, monthly_velocity = ?, monthly_profit_pool = ?, upc = COALESCE(NULLIF(?, ''), upc), notes = ?, updated_at = ? WHERE asin = ?",
                        (guard_status, adj_cogs, bb, net_profit, roi_pct, roi_pct, bsr, vel, monthly_pool, upc_val, clean_notes, now_iso, asin),
                    )
                    if guard_status in ("REJECTED_BAD_COGS", "REJECTED_PACK_AMBIGUOUS"):
                        rejected_bad_cogs += 1
                    else:
                        quarantined += 1
                    continue

                if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 30.0 or your_pool < float(MIN_VERIFIED_PROFIT_POOL):
                    cur.execute(
                        "UPDATE verified_deals SET status = 'LOW_VELOCITY_PRUNED', wholesale_cost = ?, buy_box_price = ?, net_profit = ?, roi_pct = ?, roi_percent = ?, sales_rank = ?, monthly_velocity = ?, monthly_profit_pool = ?, upc = COALESCE(NULLIF(?, ''), upc), updated_at = ? WHERE asin = ?",
                        (adj_cogs, bb, net_profit, roi_pct, roi_pct, bsr, vel, monthly_pool, upc_val, now_iso, asin),
                    )
                    pruned += 1
                    continue

                new_status = "ACTIVE"
                promoted += 1

                clean_notes = str(rec.get("notes") or "").replace("[NEEDS KEEPA VELOCITY CHECK]", "").strip()
                if guard_note:
                    clean_notes = f"{guard_note} {clean_notes}".strip()
                clean_notes = f"Your Pool: ${your_pool:.2f}/mo | {clean_notes}"

                cur.execute("""
                    UPDATE verified_deals
                    SET title = COALESCE(NULLIF(?, ''), title),
                        brand = COALESCE(NULLIF(?, ''), brand),
                        wholesale_cost = ?,
                        buy_box_price = ?,
                        net_profit = ?,
                        roi_pct = ?,
                        roi_percent = ?,
                        sales_rank = ?,
                        monthly_velocity = ?,
                        monthly_profit_pool = ?,
                        upc = COALESCE(NULLIF(?, ''), upc),
                        notes = ?,
                        status = ?,
                        updated_at = ?
                    WHERE asin = ?
                """, (title, brand, adj_cogs, bb, net_profit, roi_pct, roi_pct, bsr, vel, monthly_pool, upc_val, clean_notes, new_status, now_iso, asin))

                cur.execute("""
                    UPDATE candidate_cache
                    SET current_bb = ?, avg90_bb = ?, sales_rank = ?, drops_90 = ?, monthly_sold = ?,
                        fba_fee = ?, num_sellers = ?, status = 'ACTIVE'
                    WHERE UPPER(TRIM(asin)) = ?
                """, (bb, bb, bsr, d90, vel, fba_fee, total_sellers, asin))

            for missing_asin in set(batch) - seen_in_batch:
                cur.execute(
                    "UPDATE verified_deals SET status = 'LOW_VELOCITY_PRUNED', updated_at = ? WHERE asin = ?",
                    (now_iso, missing_asin),
                )
                pruned += 1

            conn.commit()
            if isinstance(tokens_left, (int, float)) and tokens_left < 150:
                logger.info(f"Keepa tokens low ({tokens_left}); pausing hydration until next cycle.")
                break
            time.sleep(2.0)
        except Exception as e:
            logger.warning(f"Keepa hydration batch error: {e}")
            time.sleep(5.0)

    logger.info(
        f"Keepa hydration pass finished: {promoted:,} promoted to ACTIVE | "
        f"{rejected_bad_cogs:,} rejected (bad COGS/pack) | {quarantined:,} quarantined (BCI missing UPC) | "
        f"{pruned:,} pruned below floor."
    )
    return promoted


def run_cross_catalog_match() -> int:
    if not os.path.exists(DB_PATH):
        logger.error(f"Database not found at {DB_PATH}")
        return 0

    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another cross-catalog match pass is already running; skipping overlapping run.")
        lock_fp.close()
        return 0

    try:
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        ensure_schema_and_backfill(conn)

        asin_index, upc_index, mpn_index = load_all_indexed_catalogs()
        if not asin_index and not upc_index and not mpn_index:
            conn.close()
            logger.info("No indexed catalogs available yet; skipping match cycle.")
            return 0

        cur = conn.cursor()

        cur.execute("SELECT asin FROM rejected_asins")
        rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

        protected_finalized: Set[str] = set()
        cur.execute("SELECT asin, status, notes FROM verified_deals")
        for r in cur.fetchall():
            a = str(r["asin"] or "").strip().upper()
            st = str(r["status"] or "").upper()
            nt = str(r["notes"] or "").upper()
            if st in PRESERVED_STATUSES or "FINALIZED" in st or "FINALIZED" in nt:
                protected_finalized.add(a)

        cur.execute("PRAGMA table_info(candidate_cache)")
        cand_cols = {row["name"] for row in cur.fetchall()}

        upc_col = "upc" if "upc" in cand_cols else ("ean" if "ean" in cand_cols else "''")
        mpn_col = "mpn" if "mpn" in cand_cols else ("part_number" if "part_number" in cand_cols else "''")
        pack_col = "amazon_pack_qty" if "amazon_pack_qty" in cand_cols else ("pack_count" if "pack_count" in cand_cols else "1")
        bb_col = "COALESCE(NULLIF(avg90_bb, 0), current_bb, 0)" if "avg90_bb" in cand_cols else "COALESCE(current_bb, 0)"
        vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cand_cols else "0"
        d90_col = "COALESCE(drops_90, 0)" if "drops_90" in cand_cols else "0"
        rank_col = "COALESCE(sales_rank, 0)" if "sales_rank" in cand_cols else "0"
        ref_col = "COALESCE(referral_pct, 0.15)" if "referral_pct" in cand_cols else "0.15"
        fba_col = "COALESCE(fba_fee, 0)" if "fba_fee" in cand_cols else "0"
        gate_col = "COALESCE(gating_status, 'NO')" if "gating_status" in cand_cols else "'NO'"
        sel_col = "COALESCE(num_sellers, 2)" if "num_sellers" in cand_cols else "2"
        stat_col = "COALESCE(status, '')" if "status" in cand_cols else "''"

        cur.execute(f"""
            SELECT
                asin,
                title,
                brand,
                {stat_col} AS cand_status,
                {upc_col} AS raw_upc,
                {mpn_col} AS raw_mpn,
                {pack_col} AS amz_pack,
                {bb_col} AS buy_box,
                {vel_col} AS monthly_sold,
                {d90_col} AS drops_90,
                {rank_col} AS sales_rank,
                {ref_col} AS referral_pct,
                {fba_col} AS fba_fee,
                {gate_col} AS gating_status,
                {sel_col} AS num_sellers
            FROM candidate_cache
            WHERE COALESCE({stat_col}, '') NOT IN ('PRIVATE_LABEL_TRAP', 'BLOCKED_IP_BRAND', 'REJECTED_IP', 'OVERWEIGHT', 'HIGH_RETURN_CATEGORY')
        """)

        now_iso = datetime.now(timezone.utc).isoformat()
        preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_STATUSES)
        matched_updates = 0
        asin_matches = 0
        unhydrated_queued = 0
        skipped_low_velocity = 0

        for row in cur.fetchall():
            asin = str(row["asin"] or "").strip().upper()
            if len(asin) != 10 or asin in rejected_set or asin in protected_finalized:
                continue

            title = clean_title(row["title"])
            brand = str(row["brand"] or "").strip()
            bb = float(row["buy_box"] or 0.0)
            if not brand:
                continue

            ms = int(row["monthly_sold"] or 0)
            d90 = int(row["drops_90"] or 0)
            is_unhydrated = (ms == 0 and d90 == 0 and bb <= 0.0)
            vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)

            if not is_unhydrated and vel > 0 and vel < int(MIN_VERIFIED_VELOCITY):
                skipped_low_velocity += 1
                continue

            amz_pack = max(1, int(float(row["amz_pack"] or 1)))
            gtin14 = normalize_gtin14(row["raw_upc"])
            mpn_candidates: List[str] = []
            mpn_c = clean_token(row["raw_mpn"])
            if mpn_c and len(mpn_c) >= 4:
                mpn_candidates.append(mpn_c)
            for t_mpn in extract_title_mpns(title):
                if t_mpn not in mpn_candidates:
                    mpn_candidates.append(t_mpn)

            candidates: List[Tuple[str, dict]] = []
            if asin in asin_index:
                for s in asin_index[asin]:
                    candidates.append(("EXACT_ASIN", s))
            if not candidates and gtin14 and gtin14 in upc_index:
                for s in upc_index[gtin14]:
                    candidates.append(("EXACT_UPC", s))
            if not candidates:
                for mc in mpn_candidates:
                    if mc in mpn_index:
                        for s in mpn_index[mc]:
                            if _brands_compatible(brand, s["brand"], s["vendor"]):
                                candidates.append(("BRAND_MPN", s))
                        if candidates:
                            break

            if not candidates:
                continue

            best_offer = None
            for match_type, sku in candidates:
                cat_pack = max(1, int(sku.get("pack_qty") or 1))
                raw_unit_cost = float(sku["unit_cost"])

                if amz_pack > cat_pack and (amz_pack % cat_pack == 0):
                    multiplier = amz_pack // cat_pack
                    bundle_cogs = round(raw_unit_cost * multiplier, 2)
                    eff_unit = round(raw_unit_cost / cat_pack, 2)
                elif cat_pack > amz_pack and (cat_pack % amz_pack == 0):
                    divisor = cat_pack // amz_pack
                    bundle_cogs = round(raw_unit_cost / divisor, 2)
                    eff_unit = round(bundle_cogs / amz_pack, 2)
                else:
                    bundle_cogs = round(raw_unit_cost * amz_pack, 2) if (amz_pack > 1 and cat_pack == 1) else round(raw_unit_cost, 2)
                    eff_unit = round(bundle_cogs / amz_pack, 2)

                if bundle_cogs <= 0.05:
                    continue

                is_valid, guard_status, guard_note = True, "ACTIVE", ""
                if bb > 0:
                    if bb < 12.0:
                        continue
                    ref_pct = float(row["referral_pct"] or 0.15)
                    if ref_pct > 1.0:
                        ref_pct /= 100.0
                    fba_fee = float(row["fba_fee"] or 0.0) or max(3.50, bb * 0.18)
                    is_valid, bundle_cogs, guard_status, guard_note = validate_and_normalize_deal(
                        title=title,
                        wholesale_cost=bundle_cogs,
                        buy_box_price=bb,
                        upc=sku["gtin14"] or gtin14,
                        vendor=sku["vendor"],
                        ref_pct=ref_pct,
                        fba_fee=fba_fee,
                        applied_pack=amz_pack,
                    )
                    net_profit = round(bb - (bb * ref_pct) - fba_fee - bundle_cogs, 2)
                    roi_pct = round((net_profit / bundle_cogs) * 100.0, 2)
                    if is_valid and roi_pct < 25.0:
                        continue
                else:
                    net_profit = round(float(MIN_VERIFIED_NET_PROFIT), 2)
                    roi_pct = 35.0

                if best_offer is None or (is_valid, net_profit) > (best_offer["is_valid"], best_offer["net_profit"]):
                    best_offer = {
                        "match_type": match_type,
                        "sku": sku,
                        "cat_pack": cat_pack,
                        "eff_unit": eff_unit,
                        "bundle_cogs": bundle_cogs,
                        "net_profit": net_profit,
                        "roi_pct": roi_pct,
                        "is_valid": is_valid,
                        "guard_status": guard_status,
                        "guard_note": guard_note,
                    }

            if not best_offer:
                continue

            if best_offer["match_type"] == "EXACT_ASIN":
                asin_matches += 1

            total_sellers = max(2, int(row["num_sellers"] or 2))
            our_share = max(1, round(vel / float(total_sellers + 1))) if vel > 0 else 0
            monthly_pool = round(vel * best_offer["net_profit"], 2) if vel > 0 else 0.0
            your_pool = round(our_share * best_offer["net_profit"], 2) if vel > 0 else 0.0

            if best_offer["is_valid"] and vel > 0 and your_pool < float(MIN_VERIFIED_PROFIT_POOL):
                skipped_low_velocity += 1
                continue

            rank = int(row["sales_rank"] or 0)
            vendor_up = str(best_offer["sku"]["vendor"] or "").upper()
            resolved_upc = best_offer["sku"]["gtin14"] or gtin14
            guard_note = best_offer["guard_note"]

            if not best_offer["is_valid"]:
                target_status = best_offer["guard_status"]
            elif bb >= 12.0 and vel >= int(MIN_VERIFIED_VELOCITY):
                target_status = "ACTIVE"
            elif bb < 12.0 and vendor_up in UPC_REQUIRED_VENDORS and not has_valid_upc(resolved_upc):
                target_status = "QUARANTINED_MISSING_UPC"
            else:
                target_status = "NEEDS_KEEPA_HYDRATION"
                unhydrated_queued += 1

            notes = _build_verification_notes(
                sku=best_offer["sku"],
                match_type=best_offer["match_type"],
                amz_pack=amz_pack,
                cat_pack=best_offer["cat_pack"],
                effective_unit_cost=best_offer["eff_unit"],
                bundle_cogs=best_offer["bundle_cogs"],
                net_profit=best_offer["net_profit"],
                roi_pct=best_offer["roi_pct"],
                sales_rank=rank,
                gating_status=row["gating_status"],
                unhydrated=(target_status == "NEEDS_KEEPA_HYDRATION"),
            )
            if guard_note:
                notes = f"{guard_note} {notes}".strip()

            cur.execute(f"""
                INSERT INTO verified_deals (
                    asin, title, brand, vendor, wholesale_cost, buy_box_price,
                    net_profit, roi_pct, roi_percent, sales_rank, monthly_velocity,
                    monthly_profit_pool, notes, direct_url, upc, mpn, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    title = COALESCE(NULLIF(excluded.title, ''), verified_deals.title),
                    brand = excluded.brand,
                    vendor = excluded.vendor,
                    wholesale_cost = excluded.wholesale_cost,
                    buy_box_price = COALESCE(NULLIF(excluded.buy_box_price, 0), verified_deals.buy_box_price),
                    net_profit = excluded.net_profit,
                    roi_pct = excluded.roi_pct,
                    roi_percent = excluded.roi_percent,
                    sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                    monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                    monthly_profit_pool = MAX(excluded.monthly_profit_pool, COALESCE(verified_deals.monthly_profit_pool, 0)),
                    notes = excluded.notes,
                    direct_url = COALESCE(NULLIF(excluded.direct_url, ''), verified_deals.direct_url),
                    upc = COALESCE(NULLIF(excluded.upc, ''), verified_deals.upc),
                    mpn = COALESCE(NULLIF(excluded.mpn, ''), verified_deals.mpn),
                    status = CASE
                        WHEN verified_deals.status IN ({preserved_sql}) THEN verified_deals.status
                        ELSE excluded.status
                    END,
                    updated_at = excluded.updated_at
            """, (
                asin,
                title or best_offer["sku"]["title"][:180],
                brand,
                best_offer["sku"]["vendor"],
                best_offer["bundle_cogs"],
                bb,
                best_offer["net_profit"],
                best_offer["roi_pct"],
                best_offer["roi_pct"],
                rank,
                vel,
                monthly_pool,
                notes,
                best_offer["sku"]["direct_url"],
                resolved_upc,
                best_offer["sku"]["mpn"],
                target_status,
                now_iso,
            ))

            if "matched_vendor" in cand_cols and "wholesale_cost" in cand_cols:
                cur.execute("""
                    UPDATE candidate_cache
                    SET matched_vendor = ?, wholesale_cost = ?
                    WHERE asin = ?
                """, (best_offer["sku"]["vendor"], best_offer["bundle_cogs"], asin))

            matched_updates += 1

        conn.commit()
        logger.info(
            f"Cross-catalog match pass complete: {matched_updates:,} matches upserted "
            f"({asin_matches:,} direct ASIN | {unhydrated_queued:,} staged in NEEDS_KEEPA_HYDRATION | "
            f"skipped {skipped_low_velocity:,} low-velocity)."
        )

        hydrate_staged_keepa_leads(conn, max_asins=400)

        conn.close()
        return matched_updates
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def run_daemon(interval_seconds: int = 1800) -> None:
    logger.info(f"Auto Cross-Catalog Matcher & Hydrator Daemon v3.8 ACTIVE (interval: {interval_seconds}s)...")
    while True:
        try:
            run_cross_catalog_match()
            time.sleep(interval_seconds)
        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.error(f"Cross-catalog matcher error: {e}")
            time.sleep(30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Universal Cross-Catalog Matcher & Keepa Hydrator Daemon v3.8")
    parser.add_argument("--run-once", action="store_true", help="Run a single match + hydration pass and exit")
    parser.add_argument("--interval", type=int, default=1800, help="Loop interval in seconds")
    args = parser.parse_args()

    if args.run_once:
        run_cross_catalog_match()
    else:
        run_daemon(interval_seconds=args.interval)
