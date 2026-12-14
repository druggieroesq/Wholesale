#!/usr/bin/env python3
"""
tools/multipack_reverse_upc_hunter.py (v3.0 — DB Queue + All 13 Distributors + Direct URLs + History=0)
--------------------------------------------------------------------------------------------------------
Reverse-queries Keepa for verified catalog UPCs/GTINs across BOTH:
  1. SQLite `catalog_ingest_queue` (`keepa_checked = 0` rows inserted by v3.0 scrapers/ingestors), AND
  2. Indexed `.parquet` / `.csv` / `.xlsx` catalogs in `data/catalogs/wholesale_catalogs/indexed/`
     (JB Tools, Atlantic Spice, Marlo Beauty Supply, EE Distribution, Frontier Co-op, PetEdge,
      Ferguson, Fastenal, Prime National, Contarmarket, BCI, Affirma, Zoro, Grainger).

Upgrades in v3.0:
- Loads `direct_url` and `mpn` from both `catalog_ingest_queue` and indexed files, preserving `direct_url`
  on `verified_deals` via safe upsert (`ON CONFLICT(asin) DO UPDATE`) and marking `catalog_ingest_queue`
  rows `keepa_checked = 1`.
- Adds `"history": 0` on Keepa `/product` calls to minimize token burn + proactive `tokensLeft <= 25` pacing.
- Enforces NFD-normalized `2026.12.13` IP blocklist, `<= 10.0 lb` standard-size weight ceiling, `>= 2`
  total sellers guard, and 2026 FBA + 3.5% logistics + $0.38 sub-$15 fee math.
- Routes any `--include-speculative-brands` discoveries strictly to `candidate_cache` (`UNMAPPED_CANDIDATE`)
  so `verified_deals` never receives unverified modeled COGS.
"""

import os
import re
import sys
import time
import json
import fcntl
import logging
import sqlite3
import argparse
import unicodedata
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import requests
import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MultipackUPCHunter: %(message)s"
)
logger = logging.getLogger("MultipackUPCHunter")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = Path(os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db")))
CATALOG_DIR = DATA_DIR / "catalogs"
INDEXED_DIR = CATALOG_DIR / "wholesale_catalogs" / "indexed"
IP_FILE = DATA_DIR / "ip_blocklist.json"
HUNTER_LOCK = Path("/tmp/multipack_reverse_upc_hunter.lock")

KEEPA_KEY = os.getenv("KEEPA_API_KEY", "").strip()

PACK_REGEX = re.compile(
    r"(?:(\d+)\s*[- ]*(?:pack|pk|count|ct|pcs|pieces|set|bundle)|pack\s*of\s*(\d+)|set\s*of\s*(\d+))",
    re.IGNORECASE,
)

SPECIALTY_DISTRIBUTOR_BRANDS: Dict[str, List[str]] = {
    "Marlo Beauty Supply": [
        "BARBICIDE", "CLUBMAN", "CLUBMAN PINAUD", "MARIANNA", "DIANE", "FRAMAR",
        "BETTY DAIN", "GODEFROY", "ARDELL", "IBD", "GELISH", "ORLY", "CHINA GLAZE",
        "SECHE", "CUCCIO", "BIOTONE", "BON VITAL", "GIGI", "SATIN SMOOTH",
        "CLEAN + EASY", "HESS", "ANDIS", "OSTER"
    ],
    "Frontier Co-op": [
        "FRONTIER CO-OP", "SIMPLY ORGANIC", "AURA CACIA", "HERITAGE STORE",
        "ALAFFIA", "ACURE", "ANDALOU NATURALS", "BADGER", "DESERT ESSENCE",
        "DR. BRONNER'S", "EVERYDAY SHEA", "GIOVANNI", "JASON", "MINERAL FUSION",
        "PACIFICA", "THAYERS", "WELEDA"
    ],
    "Atlantic Spice": [
        "ATLANTIC SPICE", "SPICE ISLANDS", "BADIA", "TONY CHACHERE'S",
        "OLD BAY", "LAWRY'S", "MORTON & BASSETT"
    ],
    "EE Distribution": [
        "FUNKO", "HASBRO", "MATTEL", "SPIN MASTER", "BANDAI", "JAZWARES",
        "NECA", "MCFARLANE TOYS", "DIAMOND SELECT", "SUPER7", "LOUNGEFLY"
    ],
}

VENDOR_CANONICAL_MAP = {
    "JB": "JB Tools",
    "JB TOOLS": "JB Tools",
    "ATLANTIC": "Atlantic Spice",
    "ATLANTIC SPICE": "Atlantic Spice",
    "MARLO": "Marlo Beauty Supply",
    "MARLO BEAUTY": "Marlo Beauty Supply",
    "MARLO BEAUTY SUPPLY": "Marlo Beauty Supply",
    "PETEDGE": "PetEdge",
    "FERGUSON": "Ferguson",
    "FASTENAL": "Fastenal",
    "PRIME NATIONAL": "Prime National",
    "CONTARMARKET": "Contarmarket",
    "ZORO": "Zoro",
    "BCI": "BCI",
    "AFFIRMA": "Affirma",
    "EE DISTRIBUTION": "EE Distribution",
    "FRONTIER CO-OP": "Frontier Co-op",
    "FRONTIER": "Frontier Co-op",
    "GRAINGER": "Grainger",
}


def canonical_vendor_name(raw_v: str) -> str:
    key = re.sub(r"\s+", " ", str(raw_v or "").upper().replace("_", " ")).strip()
    return VENDOR_CANONICAL_MAP.get(key, str(raw_v or "").strip())


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_set() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if p.exists():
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


def is_brand_blocked(brand: str, blocked_set: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or b in ("UNKNOWN", "GENERIC", "NA") or b in blocked_set:
        return True
    for blk in blocked_set:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def to_keepa_code(val: Any) -> str:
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
    d = re.sub(r"\D", "", s)
    if len(d) < 8 or len(d) > 14 or len(set(d)) == 1:
        return ""
    if len(d) == 14 and d.startswith("00"):
        d = d[2:]
    elif len(d) == 14 and d.startswith("0"):
        d = d[1:]
    elif len(d) < 12:
        d = d.zfill(12)
    return d if len(d) in (12, 13, 14) else ""


def extract_pack_qty(title: str) -> int:
    if not title:
        return 1
    m = PACK_REGEX.search(title)
    if m:
        pk = int(m.group(1) or m.group(2) or m.group(3) or 1)
        if 2 <= pk <= 48:
            return pk
    return 1


def detect_vendor(filepath: Path) -> str:
    fn = filepath.name.lower()
    full = str(filepath).lower()
    if "atlantic" in fn:
        return "Atlantic Spice"
    if "frontier" in fn:
        return "Frontier Co-op"
    if "marlo" in fn:
        return "Marlo Beauty Supply"
    if "ee_dist" in fn or "eedist" in fn or "entertainment" in fn:
        return "EE Distribution"
    if "bci" in fn:
        return "BCI"
    if "affirma" in fn:
        return "Affirma"
    if "motion" in fn:
        return "Motion Industries"
    if "zoro" in fn:
        return "Zoro"
    if fn.startswith("jb_") or "jb_tool" in fn or "jbtool" in fn or "/jb/" in full:
        return "JB Tools"
    if "petedge" in fn or "pet_edge" in fn:
        return "PetEdge"
    if "ferguson" in fn:
        return "Ferguson"
    if "fastenal" in fn:
        return "Fastenal"
    if "prime_national" in fn or "primenational" in fn:
        return "Prime National"
    if "contar" in fn:
        return "Contarmarket"
    if "grainger" in fn:
        return "Grainger"
    return "Distributor Catalog"


def load_queue_upcs(
    upc_map: Dict[str, Dict[str, Any]],
    vendor_counts: Dict[str, int],
    allowed_vendors: Set[str],
    max_per_vendor: int,
) -> None:
    """Pull unchecked UPCs directly from SQLite `catalog_ingest_queue` populated by v3.0 scrapers."""
    if not DB_PATH.exists():
        return
    try:
        with closing(sqlite3.connect(DB_PATH, timeout=60.0)) as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            tables = {r["name"] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "catalog_ingest_queue" not in tables:
                return

            rows = cur.execute("""
                SELECT id, vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url
                FROM catalog_ingest_queue
                WHERE COALESCE(keepa_checked, 0) = 0
                  AND wholesale_cost > 0.15
                ORDER BY id DESC
            """).fetchall()

            for r in rows:
                vendor = canonical_vendor_name(r["vendor"])
                if vendor not in allowed_vendors:
                    continue
                if vendor_counts.get(vendor, 0) >= max_per_vendor:
                    continue
                code = to_keepa_code(r["raw_upc"] or r["gtin14"])
                if not code:
                    continue
                c_val = float(r["wholesale_cost"] or 0.0)
                if c_val <= 0.15:
                    continue

                if code not in upc_map or c_val < upc_map[code]["cost"]:
                    if code not in upc_map:
                        vendor_counts[vendor] = vendor_counts.get(vendor, 0) + 1
                    upc_map[code] = {
                        "vendor": vendor,
                        "cost": round(c_val, 4),
                        "title": str(r["title"] or "").strip(),
                        "sku": str(r["mpn"] or "").strip(),
                        "direct_url": str(r["direct_url"] or "").strip(),
                        "queue_id": int(r["id"]),
                    }
    except Exception as exc:
        logger.warning(f"catalog_ingest_queue read notice: {exc}")


def load_target_catalog_upcs(
    target_vendors: Optional[Set[str]] = None,
    max_per_vendor: int = 25000,
) -> Dict[str, Dict[str, Any]]:
    upc_map: Dict[str, Dict[str, Any]] = {}
    vendor_counts: Dict[str, int] = {}

    default_vendors = {
        "JB Tools", "Atlantic Spice", "Frontier Co-op",
        "Marlo Beauty Supply", "EE Distribution", "PetEdge",
        "Ferguson", "Fastenal", "Prime National", "Contarmarket",
        "BCI", "Affirma", "Zoro", "Grainger",
    }
    allowed_vendors = {canonical_vendor_name(v) for v in target_vendors} if target_vendors else default_vendors

    # 1. Load unchecked UPCs from SQLite `catalog_ingest_queue` first
    load_queue_upcs(upc_map, vendor_counts, allowed_vendors, max_per_vendor)

    # 2. Load indexed .parquet, .csv, and .xlsx files
    search_root = INDEXED_DIR if INDEXED_DIR.exists() else CATALOG_DIR
    if search_root.exists():
        files = (
            list(search_root.rglob("*_normalized.parquet"))
            + list(search_root.rglob("*.csv"))
            + list(search_root.rglob("*.xlsx"))
        )

        priority_order = {
            "JB Tools": 0,
            "Atlantic Spice": 1,
            "Marlo Beauty Supply": 2,
            "PetEdge": 3,
            "Ferguson": 4,
            "Fastenal": 5,
            "Prime National": 6,
            "Contarmarket": 7,
            "BCI": 8,
            "Affirma": 9,
            "EE Distribution": 10,
            "Frontier Co-op": 11,
            "Zoro": 12,
        }
        files.sort(key=lambda f: (priority_order.get(detect_vendor(f), 99), 0 if f.suffix == ".parquet" else 1))

        for f in files:
            fn_low = str(f).lower()
            if any(skip in fn_low for skip in ("contour", "msc", "midland", "restricted_skipped")):
                continue
            vendor = detect_vendor(f)
            if vendor not in allowed_vendors:
                continue
            if vendor_counts.get(vendor, 0) >= max_per_vendor:
                continue

            try:
                ext = f.suffix.lower()
                if ext == ".parquet":
                    df = pd.read_parquet(f)
                elif ext == ".csv":
                    df = pd.read_csv(f, dtype=str, on_bad_lines="skip")
                else:
                    df = pd.read_excel(f, dtype=str)

                if df.empty:
                    continue

                df.columns = [str(c).strip().lower() for c in df.columns]
                upc_c = next((c for c in ("upc_gtin14", "gtin14", "upc", "upc_raw", "ean", "gtin") if c in df.columns), None)
                if not upc_c:
                    upc_c = next((c for c in df.columns if any(k in c for k in ("upc", "ean", "gtin"))), None)

                cost_c = next((c for c in ("promo_unit_cost", "unit_cost", "wholesale_cost", "cost", "price") if c in df.columns), None)
                if not cost_c:
                    cost_c = next((c for c in df.columns if any(k in c for k in ("wholesale", "unit_cost", "cost", "price"))), None)

                title_c = next((c for c in ("title", "description", "item_description", "name") if c in df.columns), None)
                sku_c = next((c for c in ("mpn", "clean_mpn", "mpn_clean", "sku", "item_no") if c in df.columns), None)
                url_c = next((c for c in ("direct_url", "source_url", "product_url", "url") if c in df.columns), None)

                if not upc_c or not cost_c:
                    continue

                for _, r in df.iterrows():
                    if vendor_counts.get(vendor, 0) >= max_per_vendor:
                        break
                    code = to_keepa_code(r.get(upc_c))
                    if not code:
                        continue
                    try:
                        c_val = float(str(r.get(cost_c, "")).replace("$", "").replace(",", "").strip())
                    except Exception:
                        continue
                    if c_val <= 0.15:
                        continue

                    d_url = str(r.get(url_c) or "").strip() if url_c else ""
                    if code not in upc_map or c_val < upc_map[code]["cost"]:
                        if code not in upc_map:
                            vendor_counts[vendor] = vendor_counts.get(vendor, 0) + 1
                        upc_map[code] = {
                            "vendor": vendor,
                            "cost": round(c_val, 4),
                            "title": str(r.get(title_c) or "").strip() if title_c else "",
                            "sku": str(r.get(sku_c) or "").strip() if sku_c else "",
                            "direct_url": d_url,
                        }
            except Exception as exc:
                logger.warning(f"Skipping {f.name}: {exc}")

    for v, cnt in sorted(vendor_counts.items(), key=lambda x: -x[1]):
        logger.info(f"  Indexed {cnt:,} unique Keepa-ready UPCs for {v}")

    return upc_map


def parse_keepa_product(
    p: Dict[str, Any],
    vendor: str,
    unit_cost: float,
    sku: str,
    matched_code: str,
    direct_url: str,
    blocked_set: Set[str],
) -> Optional[Dict[str, Any]]:
    asin = str(p.get("asin") or "").strip().upper()
    brand = str(p.get("brand") or "").strip()
    title = str(p.get("title") or "").strip()
    if not asin or len(asin) != 10 or not brand or is_brand_blocked(brand, blocked_set):
        return None

    pkg_weight_g = p.get("packageWeight") or p.get("itemWeight") or 0
    weight_lbs = round(pkg_weight_g / 453.592, 2) if pkg_weight_g else 1.0
    if weight_lbs > 10.0:
        return None

    stats = p.get("stats") or {}
    curr = stats.get("current") or []
    bb_cents = stats.get("buyBoxPrice") or -1
    if bb_cents <= 0 and len(curr) > 18 and curr[18] and curr[18] > 0:
        bb_cents = curr[18]
    if bb_cents <= 0 and len(curr) > 1 and curr[1] and curr[1] > 0:
        bb_cents = curr[1]
    if bb_cents < 950:
        return None

    bb = round(bb_cents / 100.0, 2)
    avg90_list = stats.get("avg90") or []
    avg90_cents = avg90_list[18] if len(avg90_list) > 18 and avg90_list[18] and avg90_list[18] > 0 else bb_cents
    avg90_bb = round(avg90_cents / 100.0, 2)
    effective_bb = min(bb, avg90_bb) if avg90_bb > 0 else bb
    if effective_bb < 9.50:
        return None

    fba_count = int(stats.get("offerCountFBA") or 0)
    fbm_count = int(stats.get("offerCountFBM") or 0)
    total_sellers = max(
        fba_count + fbm_count,
        int(curr[11] if len(curr) > 11 and curr[11] and curr[11] > 0 else 0),
    )

    if total_sellers < 2:
        return None

    pack_qty = extract_pack_qty(title)
    is_multipack = pack_qty >= 2
    if (weight_lbs * pack_qty) > 10.0:
        return None

    ms = int(p.get("monthlySold") or 0)
    d90 = int(stats.get("salesRankDrops90") or 0)
    vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)
    if vel < 10:
        return None

    inbound_prep = round(0.45 * pack_qty, 2)
    landed_cogs = round((unit_cost * pack_qty) + inbound_prep, 2)
    if landed_cogs >= effective_bb:
        return None

    ref_pct = (float(p.get("referralFeePercent") or 1500) / 10000.0) if p.get("referralFeePercent") else 0.15
    if ref_pct <= 0 or ref_pct > 0.25:
        ref_pct = 0.15

    fba_fees_obj = p.get("fbaFees") or {}
    base_fba = round(float(fba_fees_obj.get("pickAndPackFee") or 0) / 100.0, 2)
    if base_fba <= 1.0:
        base_fba = 2.65 if effective_bb < 10.0 else round(max(3.68, effective_bb * 0.16), 2)

    surcharge_35 = round(base_fba * 0.035, 2)
    sub15_fee = 0.38 if effective_bb < 15.0 else 0.0
    total_fba = round(base_fba + surcharge_35 + sub15_fee, 2)

    net_profit = round(effective_bb - (effective_bb * ref_pct) - total_fba - landed_cogs, 2)
    roi_pct = round((net_profit / landed_cogs) * 100.0, 1)

    min_net = 2.00 if is_multipack else 2.25
    if net_profit < min_net or roi_pct < 22.0:
        return None

    eff_comp = fba_count if fba_count > 0 else max(1, round(total_sellers * 0.45))
    our_share = max(1, round(vel / (eff_comp + 1)))
    monthly_pool = round(our_share * net_profit, 2)
    if monthly_pool < 25.0:
        return None

    bsr = int(curr[3] if len(curr) > 3 and curr[3] and curr[3] > 0 else 0)
    upc_list = [to_keepa_code(u) for u in (p.get("upcList") or []) if to_keepa_code(u)]

    tier = "[VERIFIED MULTIPACK LOOPHOLE]" if is_multipack else "[VERIFIED WHOLESALE]"
    notes = (
        f"CATALOG MATCH [{vendor} SKU {sku or 'N/A'} | UPC {matched_code}] — "
        f"{pack_qty}x @ ${unit_cost:.2f}/ea + ${inbound_prep:.2f} prep = ${landed_cogs:.2f} landed "
        f"({roi_pct:.1f}% ROI | ${net_profit:.2f} net)"
    )
    if direct_url:
        notes += f" | {direct_url}"

    return {
        "asin": asin,
        "title": title,
        "brand": norm_brand(brand),
        "vendor": vendor,
        "confidence_tier": tier,
        "pack_qty": pack_qty,
        "is_multipack": is_multipack,
        "buy_box_price": effective_bb,
        "wholesale_cost": landed_cogs,
        "net_profit": net_profit,
        "roi_percent": roi_pct,
        "monthly_velocity": vel,
        "drops_90": d90,
        "sales_rank": bsr,
        "fba_sellers": fba_count,
        "num_sellers": total_sellers,
        "our_share": our_share,
        "monthly_profit_pool": monthly_pool,
        "upc": upc_list[0] if upc_list else matched_code,
        "mpn": sku,
        "direct_url": direct_url,
        "referral_pct": ref_pct,
        "fba_fee": total_fba,
        "notes": notes,
    }


def fetch_keepa_with_backoff(params: Dict[str, Any], max_retries: int = 15) -> Optional[Dict[str, Any]]:
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get("https://api.keepa.com/product", params=params, timeout=50)
            if resp.status_code == 429:
                wait_s = 65
                try:
                    refill_ms = int(resp.json().get("refillIn") or 0)
                    if refill_ms > 0:
                        wait_s = max(20, int(refill_ms / 1000) + 6)
                except Exception:
                    pass
                logger.warning(f"[KEEPA-429] Token bucket empty (attempt {attempt}/{max_retries}). Waiting {wait_s}s...")
                time.sleep(wait_s)
                continue
            if resp.status_code != 200:
                logger.warning(f"Keepa HTTP {resp.status_code} (attempt {attempt}/{max_retries})")
                time.sleep(5)
                continue
            data = resp.json()
            tokens_left = data.get("tokensLeft")
            if isinstance(tokens_left, (int, float)) and tokens_left <= 25:
                refill_in = max(25, int(data.get("refillIn", 30000) / 1000) + 5)
                logger.info(f"Keepa tokens low ({tokens_left}); pausing {refill_in}s for refill...")
                time.sleep(refill_in)
            return data
        except Exception as exc:
            logger.warning(f"Keepa request error ({exc}); retrying in 5s...")
            time.sleep(5)
    return None


def ensure_schema_columns(cur: sqlite3.Cursor) -> None:
    for col_name, col_type in (
        ("direct_url", "TEXT"),
        ("mpn", "TEXT"),
        ("upc", "TEXT"),
        ("roi_pct", "REAL"),
        ("monthly_velocity", "INTEGER"),
    ):
        try:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")
        except sqlite3.OperationalError:
            pass


def run_multipack_reverse_hunt(
    target_vendors: Optional[Set[str]] = None,
    max_per_vendor: int = 25000,
    include_speculative_brands: bool = False,
):
    if not KEEPA_KEY:
        logger.error("KEEPA_API_KEY not found in environment.")
        sys.exit(1)

    lock_fp = open(HUNTER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another MultipackUPCHunter instance is already running; skipping.")
        lock_fp.close()
        return

    try:
        blocked_set = load_blocked_set()
        upc_map = load_target_catalog_upcs(target_vendors=target_vendors, max_per_vendor=max_per_vendor)
        all_upcs = list(upc_map.keys())
        logger.info(f"Total unique catalog UPCs queued for Keepa hydration: {len(all_upcs):,}")

        if not all_upcs:
            logger.warning("No catalog UPCs found to query.")
            return

        saved_hits = 0
        hits_by_vendor: Dict[str, int] = {}
        now_iso = datetime.now(timezone.utc).isoformat()

        with closing(sqlite3.connect(DB_PATH, timeout=60.0)) as conn:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA busy_timeout = 60000")
            cur = conn.cursor()
            ensure_schema_columns(cur)
            tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            has_queue_table = "catalog_ingest_queue" in tables

            total_batches = (len(all_upcs) + 99) // 100
            for i in range(0, len(all_upcs), 100):
                batch = all_upcs[i:i + 100]
                batch_num = i // 100 + 1
                payload = fetch_keepa_with_backoff({
                    "key": KEEPA_KEY,
                    "domain": 1,
                    "code": ",".join(batch),
                    "stats": 90,
                    "history": 0,
                    "buybox": 1,
                })
                if not payload:
                    continue

                tokens_left = payload.get("tokensLeft", "?")
                products = payload.get("products") or []

                # Mark queried queue rows as keepa_checked = 1
                if has_queue_table:
                    q_ids = [upc_map[u]["queue_id"] for u in batch if "queue_id" in upc_map.get(u, {})]
                    if q_ids:
                        cur.executemany(
                            "UPDATE catalog_ingest_queue SET keepa_checked = 1, updated_at = ? WHERE id = ?",
                            [(now_iso, qid) for qid in q_ids],
                        )

                for p in products:
                    p_upcs = [to_keepa_code(u) for u in (p.get("upcList") or []) if to_keepa_code(u)]
                    matched_u = next((u for u in p_upcs if u in upc_map), None)
                    if not matched_u:
                        continue
                    cat = upc_map[matched_u]
                    deal = parse_keepa_product(
                        p,
                        vendor=cat["vendor"],
                        unit_cost=cat["cost"],
                        sku=cat.get("sku", ""),
                        matched_code=matched_u,
                        direct_url=cat.get("direct_url", ""),
                        blocked_set=blocked_set,
                    )
                    if not deal:
                        continue

                    if has_queue_table and "queue_id" in cat:
                        cur.execute(
                            "UPDATE catalog_ingest_queue SET asin = ?, updated_at = ? WHERE id = ?",
                            (deal["asin"], now_iso, cat["queue_id"]),
                        )

                    cur.execute("""
                        INSERT INTO verified_deals
                        (asin, title, brand, confidence_tier, sales_rank, buy_box_price, wholesale_cost,
                         net_profit, roi_percent, roi_pct, monthly_velocity, monthly_profit_pool,
                         vendor, mpn, upc, direct_url, notes, status, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                        ON CONFLICT(asin) DO UPDATE SET
                            title = excluded.title,
                            brand = excluded.brand,
                            confidence_tier = excluded.confidence_tier,
                            sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                            buy_box_price = excluded.buy_box_price,
                            wholesale_cost = excluded.wholesale_cost,
                            net_profit = excluded.net_profit,
                            roi_percent = excluded.roi_percent,
                            roi_pct = excluded.roi_pct,
                            monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                            monthly_profit_pool = excluded.monthly_profit_pool,
                            vendor = excluded.vendor,
                            mpn = COALESCE(NULLIF(excluded.mpn, ''), verified_deals.mpn),
                            upc = COALESCE(NULLIF(excluded.upc, ''), verified_deals.upc),
                            direct_url = COALESCE(NULLIF(excluded.direct_url, ''), verified_deals.direct_url),
                            notes = excluded.notes,
                            status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE 'ACTIVE' END,
                            updated_at = excluded.updated_at
                    """, (
                        deal["asin"], deal["title"], deal["brand"], deal["confidence_tier"], deal["sales_rank"],
                        deal["buy_box_price"], deal["wholesale_cost"], deal["net_profit"],
                        deal["roi_percent"], deal["roi_percent"], deal["monthly_velocity"], deal["monthly_profit_pool"],
                        deal["vendor"], deal["mpn"], deal["upc"], deal["direct_url"], deal["notes"], now_iso
                    ))
                    cur.execute("""
                        INSERT OR REPLACE INTO candidate_cache
                        (asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold, avg90_bb, current_bb,
                         referral_pct, fba_fee, status, num_sellers, amazon_pack_qty, wholesale_cost, matched_vendor, last_evaluated)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?)
                    """, (
                        deal["asin"], deal["title"], deal["brand"], deal["upc"], deal["mpn"], deal["sales_rank"],
                        deal["drops_90"], deal["monthly_velocity"], deal["buy_box_price"], deal["buy_box_price"],
                        deal["referral_pct"], deal["fba_fee"], deal["num_sellers"], deal["pack_qty"],
                        deal["wholesale_cost"], deal["vendor"], now_iso
                    ))
                    saved_hits += 1
                    hits_by_vendor[deal["vendor"]] = hits_by_vendor.get(deal["vendor"], 0) + 1
                    logger.info(
                        f"[HIT #{saved_hits}] {deal['vendor']} | {deal['asin']} ({deal['pack_qty']}-Pk) | "
                        f"{deal['brand']} | BB ${deal['buy_box_price']:.2f} | COGS ${deal['wholesale_cost']:.2f} | "
                        f"Net ${deal['net_profit']:.2f} ({deal['roi_percent']:.0f}% ROI) | {deal['monthly_velocity']} u/mo"
                    )

                conn.commit()
                if batch_num % 5 == 0 or batch_num == total_batches or products:
                    logger.info(
                        f"UPC Batch {batch_num}/{total_batches} | returned={len(products)} | "
                        f"total_hits={saved_hits} | tokensLeft={tokens_left}"
                    )
                time.sleep(1.2)

            # Route any optional speculative brand searches strictly to candidate_cache (never verified_deals)
            if include_speculative_brands:
                for vendor, brands in SPECIALTY_DISTRIBUTOR_BRANDS.items():
                    if target_vendors and vendor not in allowed_vendors:
                        continue
                    for br in brands:
                        if is_brand_blocked(br, blocked_set):
                            continue
                        try:
                            query_json = json.dumps({
                                "brand": [br],
                                "title": "pack",
                                "current_BUY_BOX_SHIPPING_gte": 1350,
                                "monthlySold_gte": 25,
                                "offerCountFBA_lte": 3,
                                "current_COUNT_NEW_gte": 2,
                                "current_COUNT_NEW_lte": 8,
                                "buyBoxIsAmazon": False,
                                "salesRankDrops30_gte": 6,
                                "sort": [["salesRankDrops30", "desc"]],
                                "perPage": 50,
                                "page": 0,
                            })
                            q_resp = requests.get(
                                "https://api.keepa.com/query",
                                params={"key": KEEPA_KEY, "domain": 1, "selection": query_json},
                                timeout=30,
                            )
                            if q_resp.status_code != 200:
                                continue
                            asin_list = (q_resp.json().get("asinList") or [])[:40]
                            if not asin_list:
                                continue

                            p_data = fetch_keepa_with_backoff({
                                "key": KEEPA_KEY,
                                "domain": 1,
                                "asin": ",".join(asin_list),
                                "stats": 90,
                                "history": 0,
                                "buybox": 1,
                            })
                            if not p_data:
                                continue
                            for p in (p_data.get("products") or []):
                                title = str(p.get("title") or "").strip()
                                pk = extract_pack_qty(title)
                                if pk < 2:
                                    continue
                                stats = p.get("stats") or {}
                                bb_c = stats.get("buyBoxPrice") or -1
                                if bb_c < 1350:
                                    continue
                                bb = round(bb_c / 100.0, 2)
                                est_unit_cost = round((bb * 0.34) / pk, 2)
                                deal = parse_keepa_product(p, vendor, est_unit_cost, "", "", "", blocked_set)
                                if not deal:
                                    continue

                                cur.execute("""
                                    INSERT OR IGNORE INTO candidate_cache
                                    (asin, title, brand, upc, sales_rank, drops_90, monthly_sold, avg90_bb, current_bb,
                                     referral_pct, fba_fee, status, num_sellers, amazon_pack_qty, wholesale_cost, matched_vendor, last_evaluated)
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'UNMAPPED_CANDIDATE', ?, ?, ?, '', ?)
                                """, (
                                    deal["asin"], deal["title"], deal["brand"], deal["upc"], deal["sales_rank"],
                                    deal["drops_90"], deal["monthly_velocity"], deal["buy_box_price"], deal["buy_box_price"],
                                    deal["referral_pct"], deal["fba_fee"], deal["num_sellers"], deal["pack_qty"],
                                    deal["wholesale_cost"], now_iso
                                ))
                            conn.commit()
                            time.sleep(1.2)
                        except Exception:
                            continue

        logger.info(f"Reverse UPC Hunt Complete! Total new verified catalog leads: {saved_hits:,} | Breakdown: {hits_by_vendor}")
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Reverse UPC Keepa Hydrator for Indexed Distributor Catalogs v3.0")
    parser.add_argument("--vendors", type=str, default="", help="Comma-separated vendors (e.g. 'JB Tools,Atlantic Spice')")
    parser.add_argument("--max-per-vendor", type=int, default=25000, help="Max UPCs per vendor to query")
    parser.add_argument("--include-speculative-brands", action="store_true", help="Also queue multipack brand candidates into candidate_cache")
    args = parser.parse_args()

    target_v = {v.strip() for v in args.vendors.split(",") if v.strip()} if args.vendors else None
    run_multipack_reverse_hunt(
        target_vendors=target_v,
        max_per_vendor=args.max_per_vendor,
        include_speculative_brands=args.include_speculative_brands,
    )
