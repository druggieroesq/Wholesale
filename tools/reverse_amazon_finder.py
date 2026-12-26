#!/usr/bin/env python3
"""
tools/reverse_amazon_finder.py (v20.31 — Safe Upsert + Word-Boundary Blocklist + Auto-Finder Gate)
---------------------------------------------------------------------------------------------------
Upgrades in v20.31:
- Adds `PRESERVED_AUDIT_STATUSES` + `NOT LIKE '%FINALIZED%'` WHERE guard inside `record_deal()`
  so audited/rejected/finalized deals are never overwritten.
- Fixes `is_brand_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Gates the daily background Keepa finder subprocess behind `ENABLE_AUTO_KEEP_FINDERS=1` (default off)
  to prevent unexpected Keepa token contention or accidental Zoro runs.
- Excludes paused Zoro from `IndustrialCatalogEngine` indexing and updates the Contarmarket script
  reference to `ingest_contarmarket_catalog.py`.
- Preserves v20.30 priority catalog gate, 15-ASIN token-bucket pacing, 10-lb standard-size limits,
  2026 FBA surcharges, and safe 40-row `push_full_backlog_to_sheet.py` post-sweep sync.
"""

import os
import sys
import time
import json
import logging
import re
import fcntl
import sqlite3
import html
import subprocess
import unicodedata
from contextlib import closing
from pathlib import Path
from typing import Dict, List, Optional, Any, Set, Tuple
import requests
import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from config import (
    get_logistics_profile,
    calculate_continuous_velocity,
    get_verified_webhook_url,
    MAX_DAYS_TO_FBA,
    estimate_days_to_fba,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] HunterEngine: %(message)s",
)
logger = logging.getLogger("HunterEngine")

LOCK_FILE_PATH = "/tmp/reverse_amazon_finder.lock"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
BUY_LIST_WEBHOOK_URL = get_verified_webhook_url()
ENABLE_AUTO_KEEP_FINDERS = os.getenv("ENABLE_AUTO_KEEP_FINDERS", "0") == "1"

_raw_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip().strip('"').strip("'")
TELEGRAM_BOT_TOKEN = _raw_token[3:] if _raw_token.lower().startswith("bot") else _raw_token
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip().strip('"').strip("'")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

CATALOG_BASE_DIR = DATA_DIR / "catalogs"
INDEXED_CATALOG_DIR = CATALOG_BASE_DIR / "wholesale_catalogs" / "indexed"
DB_PATH = DATA_DIR / "hunter_engine.db"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"

DATA_DIR.mkdir(parents=True, exist_ok=True)
CATALOG_BASE_DIR.mkdir(parents=True, exist_ok=True)

STRICT_MAX_WEIGHT_LBS = 10.0
STRICT_MAX_LONGEST_IN = 18.0
STRICT_MAX_MEDIAN_IN = 14.0
STRICT_MAX_SHORTEST_IN = 8.0

STRICT_MIN_WHOLESALE_COST = 0.25
STRICT_MAX_WHOLESALE_COST = 85.00
MIN_REVIEW_RATING = 3.8
MAX_SEARCH_PAGE_DEPTH = 100
MAX_SHEET_BACKLOG_MODELED = 10500

PRESERVED_AUDIT_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "BCI_RESTRICTED",
    "BCI_OOS_DISCONTINUED",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
    "DISMISSED",
)

MEDIA_CATEGORY_GATED_BRANDS = {
    "WARNER HOME VIDEO",
    "WARNER BROS",
    "WARNER BROS.",
    "SONY MUSIC",
    "PARAMOUNT",
    "PARAMOUNT PICTURES",
}

ACCESSORY_TOKENS = {
    'bracket', 'screw', 'screws', 'bolt', 'bolts', 'gasket', 'seal',
    'plate', 'cover', 'adapter', 'harness', 'hardware kit', 'mounting kit',
    'faceplate', 'strike', 'shim', 'clip', 'spring', 'spacer',
}

PRIMARY_EQUIPMENT_TOKENS = {
    'closer', 'motor', 'pump', 'actuator', 'compressor', 'tool', 'drill',
    'saw', 'sensor', 'detector', 'lockset', 'exit device', 'valve',
}

HIGH_RETURN_TITLE_RE = re.compile(
    r"\b(shirt|t-shirt|hoodie|jacket|pants|shorts|leggings|socks|shoes|sneakers|boots|"
    r"sandals|slippers|hat|beanie|gloves apparel|jersey|dress|skirt|bra|underwear|"
    r"ceiling fan|chandelier|pendant light|floor lamp|table lamp|area rug|curtain|bedsheet)\b",
    re.IGNORECASE,
)

OVERSIZE_HEAVY_RE = re.compile(
    r"\b(potting\s*soil|planting\s*mix|mulch|litter|peat|manure|gravel|sand|rock|salt|"
    r"cu\s*ft|cubic\s*feet|pitch\s*fork|shovel|rake|wheelbarrow|kennel|crate|"
    r"50\s*lb|40\s*lb|35\s*lb|30\s*lb|25\s*lb|20\s*lb|15\s*lb|5\s*gal)\b",
    re.IGNORECASE,
)

DATED_RE = re.compile(
    r"\b(calendar|planner|agenda|dated|desk pad calendar|wall calendar|"
    r"weekly planner|monthly planner|daily planner|academic year|fiscal year|"
    r"appointment book|schedule book|202[4-7])\b",
    re.IGNORECASE,
)

SECTOR_DEFINITIONS: Dict[int, Dict[str, Any]] = {
    3760911: {"name": "Beauty & Personal Care (Marlo Beauty)", "is_root": True, "ref_fee": 0.15},
    16310101: {"name": "Grocery & Gourmet Food (Frontier / Atlantic Spice)", "is_root": True, "ref_fee": 0.15},
    165793011: {"name": "Toys & Games (EE Distribution — All Sellable Brands)", "is_root": True, "ref_fee": 0.15},
    3760901: {"name": "Health & Household (Frontier / Personal Care)", "is_root": True, "ref_fee": 0.15},
    1064954: {"name": "Office Products (Low-Return B2B Consumables)", "is_root": True, "ref_fee": 0.15},
    2619533011: {"name": "Pet Supplies (PetEdge — Consumables, Filters & Grooming)", "is_root": True, "ref_fee": 0.15},
    2617941011: {"name": "Arts, Crafts & Sewing (Adhesives, Blades & Bulk)", "is_root": True, "ref_fee": 0.15},
    2972638011: {"name": "Patio, Lawn & Garden (Irrigation, Pool & Parts)", "is_root": True, "ref_fee": 0.15},
    11091801: {"name": "Musical Instruments (Strings, Reeds & Multipacks)", "is_root": True, "ref_fee": 0.15},
    3375251: {"name": "Sports & Outdoors (Tackle, Golf & Grip Consumables)", "is_root": True, "ref_fee": 0.15},
    16310091: {"name": "Industrial & Scientific (Grainger / Motion / BCI / Fastenal)", "is_root": True, "ref_fee": 0.12},
    228013: {"name": "Tools & Home Improvement (JB Tools / BCI / Ferguson)", "is_root": True, "ref_fee": 0.15},
    15684181: {"name": "Automotive & Commercial Fleet (JB Tools / Motion)", "is_root": True, "ref_fee": 0.12},
    165796011: {"name": "Baby Products (Wipes, Feeding & Safety Consumables)", "is_root": True, "ref_fee": 0.15},
    1055398: {"name": "Home & Kitchen (Water Filters, Vacuum Bags & Storage)", "is_root": True, "ref_fee": 0.15},
    283155: {"name": "Books (Technical Manuals, Workbooks & Activity Books)", "is_root": True, "ref_fee": 0.15},
    468642: {"name": "Video Games (Card Sleeves, Cases & Accessories)", "is_root": True, "ref_fee": 0.15},
    5174: {"name": "CDs & Vinyl (Sealed Physical Media & Box Sets)", "is_root": True, "ref_fee": 0.15},
    2625373011: {"name": "Movies & TV (Sealed Collector Editions & Box Sets)", "is_root": True, "ref_fee": 0.15},
    229534: {"name": "Software (Sealed Business & Utility Suites)", "is_root": True, "ref_fee": 0.15},
    2619525011: {"name": "Appliances (OEM Water Filters, Belts & Repair Parts)", "is_root": True, "ref_fee": 0.15},
    2238192011: {"name": "Gift Cards & Party Supplies (Tableware & Event Packs)", "is_root": True, "ref_fee": 0.15},
}

SEARCH_SLICES = [
    {"price_min": 14, "price_max": 140, "bsr_min": 500, "bsr_max": 2500000, "min_sellers": 2, "max_sellers": 8, "max_fba": 0, "title_kw": "", "sort": "salesRankDrops30", "asc": False},
    {"price_min": 14, "price_max": 140, "bsr_min": 500, "bsr_max": 2500000, "min_sellers": 2, "max_sellers": 7, "max_fba": 3, "title_kw": "", "sort": "salesRankDrops30", "asc": False},
    {"price_min": 14, "price_max": 120, "bsr_min": 500, "bsr_max": 95000, "min_sellers": 2, "max_sellers": 15, "max_fba": 0, "title_kw": "", "sort": "salesRankDrops30", "asc": False},
    {"price_min": 13.5, "price_max": 55, "bsr_min": 500, "bsr_max": 65000, "min_sellers": 2, "max_sellers": 15, "max_fba": 4, "title_kw": "pack", "sort": "salesRankDrops30", "asc": False},
    {"price_min": 15, "price_max": 65, "bsr_min": 500, "bsr_max": 25000, "min_sellers": 2, "max_sellers": 15, "max_fba": 4, "title_kw": "", "sort": "salesRankDrops30", "asc": False},
    {"price_min": 18, "price_max": 85, "bsr_min": 25001, "bsr_max": 60000, "min_sellers": 2, "max_sellers": 15, "max_fba": 4, "title_kw": "", "sort": "salesRankDrops30", "asc": False},
    {"price_min": 16, "price_max": 95, "bsr_min": 60001, "bsr_max": 115000, "min_sellers": 2, "max_sellers": 15, "max_fba": 4, "title_kw": "", "sort": "salesRankDrops90", "asc": False},
    {"price_min": 55, "price_max": 180, "bsr_min": 1000, "bsr_max": 55000, "min_sellers": 2, "max_sellers": 12, "max_fba": 4, "title_kw": "", "sort": "salesRankDrops90", "asc": False},
]


def _respect_priority_catalog_gate() -> None:
    try:
        from tools.catalog_priority_gate import wait_for_priority_catalog_gate
        wait_for_priority_catalog_gate("ReverseAmazonFinder", check_interval=30)
    except Exception:
        pass


def norm_unicode_upper(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    return s.upper().strip()


def clean_brand_name(brand: str) -> str:
    b = norm_unicode_upper(brand)
    if not b:
        return ""
    b = re.sub(r'[^A-Z0-9\s&\'-]', ' ', b)
    b = re.sub(r'\b(LLC|INC|CORP|CORPORATION|CO|COMPANY|LTD|HOLDINGS|USA|ENTERPRISES)\b', '', b)
    return re.sub(r'\s+', ' ', b).strip()


def extract_root_mpn(mpn: str) -> str:
    if not mpn:
        return ""
    clean = re.sub(r'[^A-Z0-9]', '', str(mpn).upper().strip())
    return clean.lstrip('0') or clean


def normalize_barcode(code: str) -> str:
    s = str(code or "").strip()
    if "e+" in s.lower():
        try:
            s = f"{int(float(s))}"
        except Exception:
            pass
    if s.endswith(".0"):
        s = s[:-2]
    clean = re.sub(r"[^0-9]", "", s)
    if len(clean) == 11:
        clean = "0" + clean
    if len(clean) in (12, 13, 14) and len(set(clean)) > 1:
        return clean.zfill(14)
    return ""


def detect_vendor_from_path(filepath: Path) -> str:
    name_low = filepath.name.lower()
    fn = str(filepath).lower()
    if "msc" in fn:
        return "MSC Direct"
    if "midland" in fn:
        return "Midland Metal"
    if "ferguson" in fn:
        return "Ferguson"
    if "fastenal" in fn:
        return "Fastenal"
    if "imperial" in fn:
        return "Imperial Dade"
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
    if "motion" in fn:
        return "Motion Industries"
    if "zoro" in fn:
        return "Zoro"
    if name_low.startswith("jb_") or "jb_tool" in fn or "jbtool" in fn:
        return "JB Tools"
    if "grainger" in fn:
        return "Grainger"
    if "global_industrial" in fn or name_low.startswith("global_"):
        return "Global Industrial"
    if "petedge" in fn or "pet_edge" in fn:
        return "PetEdge"
    if "prime_national" in fn or "primenational" in fn:
        return "Prime National"
    if "contar" in fn:
        return "Contarmarket"
    if "affirma" in fn:
        return "Affirma"
    return filepath.stem.replace("_Catalog", "").replace("_normalized", "").upper()


def parse_pack_quantity(text: str, keepa_product: Optional[Dict[str, Any]] = None) -> int:
    if keepa_product:
        kp_qty = keepa_product.get("packageQuantity") or keepa_product.get("numberOfItems")
        if kp_qty and isinstance(kp_qty, int) and 1 < kp_qty <= 48:
            return kp_qty

    if not text:
        return 1

    t = text.lower().strip()
    m_pack = re.search(r'\b(?:pack|pk|box|case|set|bundle|lot)\s*(?:of|-|–|\s)\s*([0-9]{1,3})\b', t)
    if m_pack:
        val = int(m_pack.group(1))
        if 1 < val <= 48:
            return val

    m_hyphen = re.search(r'\b([0-9]{1,3})\s*(?:-|–|\s)?\s*(?:pack|pk|piece|pc|count|ct|bundle)\b', t)
    if m_hyphen:
        val = int(m_hyphen.group(1))
        if 1 < val <= 48:
            return val

    m_lead = re.search(r'\b([2-9]|1[0-2])\s*[xX]\s+[a-zA-Z0-9]', t)
    if m_lead:
        val = int(m_lead.group(1))
        if 1 < val <= 24:
            return val

    if re.search(r'\b(?:pair|two pack|2-pack|twin pack|double pack)\b', t):
        return 2

    return 1


def is_accessory_mismatch(amz_title: str, dist_title: str, cogs: float, bb: float) -> Tuple[bool, str]:
    cogs = float(cogs or 0.0)
    bb = float(bb or 0.0)

    if bb > 25.0 and cogs > 0:
        cost_ratio = cogs / bb
        if cost_ratio < 0.20:
            return True, f"SUB_FLOOR_COST_RATIO ({cost_ratio:.1%} < 20% floor | Potential accessory mismatch)"

    amz_t = str(amz_title).lower()
    dist_t = str(dist_title).lower()

    has_amz_equip = any(eq in amz_t for eq in PRIMARY_EQUIPMENT_TOKENS)
    has_dist_accessory = any(acc in dist_t for acc in ACCESSORY_TOKENS)
    has_amz_accessory = any(acc in amz_t for acc in ACCESSORY_TOKENS)

    if has_amz_equip and has_dist_accessory and not has_amz_accessory:
        return True, "ACCESSORY_MISMATCH (Distributor title matches accessory token but Amazon listing is parent equipment)"

    return False, "VALID"


def validate_real_buybox_and_brand_safety(
    current_bb: float,
    avg90_bb: float,
    lowest_fba: float,
    lowest_fbm: float,
    fba_sellers: int,
    total_sellers: int,
    brand: str,
    monthly_units: int = 0,
    is_multipack: bool = False,
) -> Tuple[bool, float, str]:
    if not brand or str(brand).strip().upper() in ("", "UNKNOWN", "GENERIC", "N/A"):
        return False, 0.0, "MISSING_OR_GENERIC_BRAND"

    if fba_sellers == 1 or fba_sellers > 4:
        return False, 0.0, f"FBA_WINDOW_REJECTED (fba={fba_sellers}, must be 0 or 2-4)"

    min_fbm = 2
    if fba_sellers == 0 and total_sellers < min_fbm:
        return False, 0.0, f"0_FBA_INSUFFICIENT_FBM ({total_sellers} < {min_fbm})"

    min_vel = 25 if is_multipack else (60 if fba_sellers == 0 else 40)
    if monthly_units < min_vel:
        return False, 0.0, f"VELOCITY_BELOW_TIER_FLOOR ({monthly_units} < {min_vel} u/mo)"

    active_offers = [p for p in (current_bb, lowest_fba, lowest_fbm) if p and p > 0]
    if not active_offers:
        return False, 0.0, "NO_ACTIVE_OFFERS_BUYBOX_SUPPRESSED"

    real_market_price = min(active_offers)
    if avg90_bb and avg90_bb > 0 and real_market_price > (avg90_bb * 1.35):
        return False, 0.0, f"SUPPRESSED_BUYBOX_PRICE_SPIKE (${real_market_price:.2f} vs 90d ${avg90_bb:.2f})"

    effective_price = min(real_market_price, avg90_bb) if (avg90_bb and avg90_bb > 0) else real_market_price
    tier_tag = "MULTIPACK_LOOPHOLE" if is_multipack else ("0_FBA_BUYBOX_STEAL" if fba_sellers == 0 else "VERIFIED_ACTIVE_BUYBOX")
    return True, round(effective_price, 2), tier_tag


def acquire_singleton_lock():
    try:
        lock_file = open(LOCK_FILE_PATH, "w")
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return lock_file
    except (IOError, BlockingIOError):
        logger.warning("Duplicate process detected. Exiting.")
        sys.exit(0)


class DatabaseManager:
    def __init__(self, db_path: Path = DB_PATH):
        self.db_path = db_path
        self._init_db()

    def get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _init_db(self):
        with closing(self.get_connection()) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS candidate_cache (
                    asin TEXT PRIMARY KEY,
                    title TEXT, brand TEXT, category_id INTEGER,
                    upc TEXT, ean TEXT, mpn TEXT, sales_rank INTEGER,
                    drops_90 INTEGER, monthly_sold INTEGER, avg90_bb REAL,
                    current_bb REAL, weight_lbs REAL, max_dim_in REAL,
                    volume_cuft REAL, referral_pct REAL, fba_fee REAL,
                    num_sellers INTEGER, amazon_pack_qty INTEGER,
                    is_hazmat INTEGER DEFAULT 0, last_evaluated INTEGER,
                    status TEXT, drop_reason TEXT,
                    wholesale_cost REAL, matched_vendor TEXT
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS verified_deals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    asin TEXT UNIQUE, title TEXT, brand TEXT, confidence_tier TEXT,
                    sales_rank INTEGER, buy_box_price REAL, wholesale_cost REAL,
                    max_allowable_buy_cost REAL, net_profit REAL, roi_percent REAL,
                    profit_per_dollar REAL, expected_order_profit REAL,
                    monthly_profit_pool REAL, suggested_order_size INTEGER,
                    vendor TEXT, direct_url TEXT, is_hazmat INTEGER DEFAULT 0, status TEXT,
                    created_at INTEGER, updated_at INTEGER
                )
            """)
            for col_name, col_type in (
                ("direct_url", "TEXT"),
                ("roi_pct", "REAL"),
                ("monthly_velocity", "INTEGER"),
                ("competitive_fba", "INTEGER"),
                ("notes", "TEXT"),
            ):
                try:
                    conn.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")
                except sqlite3.OperationalError:
                    pass
            conn.execute("""
                CREATE TABLE IF NOT EXISTS search_cursors (
                    slice_id TEXT PRIMARY KEY, current_page INTEGER,
                    total_discovered INTEGER, consecutive_failures INTEGER DEFAULT 0,
                    last_updated INTEGER
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS sheet_synced_leads (
                    asin TEXT PRIMARY KEY, synced_at INTEGER
                )
            """)
            conn.commit()

    def should_evaluate(self, asin: str) -> bool:
        now = int(time.time())
        with closing(self.get_connection()) as conn:
            cur = conn.cursor()
            cur.execute("SELECT status, last_evaluated, monthly_sold, drops_90 FROM candidate_cache WHERE asin = ?", (asin,))
            row = cur.fetchone()
            if not row:
                return True
            status = str(row["status"] or "").upper()
            elapsed = now - (row["last_evaluated"] or 0)
            if status in ("STRUCTURAL_REJECT", "POOR_REVIEWS", "OVERWEIGHT", "RESTRICTED_BRAND", "BLOCKED_IP_BRAND", "PRIVATE_LABEL_TRAP", "HIGH_RETURN_CATEGORY"):
                return elapsed > (30 * 86400)
            if ((row["monthly_sold"] or 0) > 0 or (row["drops_90"] or 0) > 0) and elapsed < (14 * 86400):
                return False
            return elapsed > (7 * 86400)

    def cache_candidate(self, asin: str, data: Dict[str, Any], status: str, drop_reason: str):
        now = int(time.time())
        with closing(self.get_connection()) as conn:
            conn.execute("""
                INSERT INTO candidate_cache (
                    asin, title, brand, category_id, upc, ean, mpn, sales_rank,
                    drops_90, monthly_sold, avg90_bb, current_bb, weight_lbs,
                    max_dim_in, referral_pct, fba_fee, num_sellers, amazon_pack_qty,
                    is_hazmat, last_evaluated, status, drop_reason,
                    wholesale_cost, matched_vendor
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    sales_rank = excluded.sales_rank,
                    drops_90 = CASE WHEN excluded.drops_90 > 0 THEN excluded.drops_90 ELSE candidate_cache.drops_90 END,
                    monthly_sold = CASE WHEN excluded.monthly_sold > 0 THEN excluded.monthly_sold ELSE candidate_cache.monthly_sold END,
                    avg90_bb = excluded.avg90_bb,
                    current_bb = excluded.current_bb,
                    weight_lbs = excluded.weight_lbs,
                    max_dim_in = excluded.max_dim_in,
                    num_sellers = excluded.num_sellers,
                    amazon_pack_qty = excluded.amazon_pack_qty,
                    last_evaluated = excluded.last_evaluated,
                    status = excluded.status,
                    drop_reason = excluded.drop_reason,
                    wholesale_cost = COALESCE(excluded.wholesale_cost, candidate_cache.wholesale_cost),
                    matched_vendor = COALESCE(excluded.matched_vendor, candidate_cache.matched_vendor)
            """, (
                asin, data.get("title", ""), data.get("brand", ""), data.get("category_id", 0),
                data.get("upc", ""), data.get("ean", ""), data.get("mpn", ""), data.get("sales_rank", 0),
                data.get("drops_90", 0), data.get("monthly_sold", 0), data.get("avg90_bb", 0.0),
                data.get("current_bb", 0.0), data.get("weight_lbs", 0.0),
                data.get("max_dim_in", 0.0), data.get("referral_pct", 0.15), data.get("fba_fee", 4.15),
                data.get("num_sellers", 0), data.get("amazon_pack_qty", 1),
                1 if data.get("is_hazmat") else 0, now, status, drop_reason,
                data.get("wholesale_cost"), data.get("matched_vendor"),
            ))
            conn.commit()

    def record_deal(self, deal: Dict[str, Any]):
        """v20.31: Safe upsert that never overwrites rejected, IP-blocked, or finalized deals."""
        now = int(time.time())
        preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_AUDIT_STATUSES)
        with closing(self.get_connection()) as conn:
            conn.execute(f"""
                INSERT INTO verified_deals (
                    asin, title, brand, confidence_tier, sales_rank, buy_box_price,
                    wholesale_cost, max_allowable_buy_cost, net_profit, roi_percent, roi_pct,
                    profit_per_dollar, expected_order_profit, monthly_profit_pool,
                    monthly_velocity, suggested_order_size, vendor, direct_url, notes,
                    competitive_fba, is_hazmat, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    confidence_tier = excluded.confidence_tier,
                    buy_box_price = excluded.buy_box_price,
                    wholesale_cost = excluded.wholesale_cost,
                    net_profit = excluded.net_profit,
                    roi_percent = excluded.roi_percent,
                    roi_pct = excluded.roi_pct,
                    monthly_profit_pool = excluded.monthly_profit_pool,
                    monthly_velocity = excluded.monthly_velocity,
                    suggested_order_size = excluded.suggested_order_size,
                    vendor = excluded.vendor,
                    direct_url = COALESCE(NULLIF(excluded.direct_url, ''), verified_deals.direct_url),
                    notes = excluded.notes,
                    updated_at = excluded.updated_at
                WHERE COALESCE(verified_deals.status, '') NOT IN ({preserved_sql})
                  AND UPPER(COALESCE(verified_deals.notes, '')) NOT LIKE '%FINALIZED%'
            """, (
                deal["asin"], deal["title"], deal["brand"], deal["confidence_tier"],
                deal["sales_rank"], deal["buy_box_price"], deal["wholesale_cost"],
                deal["max_allowable_buy_cost"], deal["net_profit"], deal["roi_percent"], deal["roi_percent"],
                deal["profit_per_dollar"], deal["expected_order_profit"],
                deal["monthly_profit_pool"], deal["monthly_units"], deal["suggested_order_size"],
                deal["vendor"], deal.get("direct_url", ""), deal.get("notes", ""),
                deal.get("competitive_fba", 0), 1 if deal.get("is_hazmat") else 0, "ACTIVE", now, now,
            ))
            conn.commit()


class IndustrialCatalogEngine:
    def __init__(self, db: DatabaseManager):
        self.db = db
        self.catalog_barcodes: Dict[str, Dict[str, Any]] = {}
        self.catalog_brand_mpns: Dict[str, Dict[str, Any]] = {}

    def build_index(self):
        logger.info("Recursively indexing all active distributor catalogs (excluding Zoro, MSC, Midland, Contour)...")
        self.catalog_barcodes.clear()
        self.catalog_brand_mpns.clear()

        if not CATALOG_BASE_DIR.exists():
            return

        seen_paths: Set[str] = set()
        files: List[Path] = []
        search_roots = [INDEXED_CATALOG_DIR, CATALOG_BASE_DIR] if INDEXED_CATALOG_DIR.exists() else [CATALOG_BASE_DIR]
        for root in search_roots:
            for ext in ("*.parquet", "*.csv", "*.xlsx"):
                for f in sorted(root.rglob(ext)):
                    fn_low = str(f).lower()
                    if any(skip in fn_low for skip in ("contour", "msc", "midland", "zoro", "restricted_skipped")):
                        continue
                    if f.name not in seen_paths:
                        seen_paths.add(f.name)
                        files.append(f)

        for cat_file in files:
            vendor_name = detect_vendor_from_path(cat_file)
            if any(skip in vendor_name.upper() for skip in ("CONTOUR", "MSC", "MIDLAND", "ZORO")):
                continue
            tier = "MANUFACTURER" if "manufacturer" in str(cat_file).lower() else "WHOLESALE"
            try:
                if cat_file.suffix.lower() == ".parquet":
                    df = pd.read_parquet(cat_file)
                elif cat_file.suffix.lower() == ".csv":
                    df = pd.read_csv(cat_file, low_memory=False, dtype=str, on_bad_lines="skip")
                else:
                    df = pd.read_excel(cat_file, dtype=str)

                if df.empty:
                    continue

                cols = {str(c).lower().strip(): c for c in df.columns}
                upc_col = next((v for k, v in cols.items() if any(t in k for t in ("gtin", "upc", "ean", "barcode"))), None)
                sku_col = next((v for k, v in cols.items() if any(t in k for t in ("clean_mpn", "mpn", "part_number", "item_number", "sku", "model"))), None)
                cost_col = next((v for k, v in cols.items() if any(t in k for t in ("promo_unit_cost", "unit_cost", "wholesale_cost", "wholesale", "cost", "price"))), None)
                brand_col = next((v for k, v in cols.items() if any(t in k for t in ("brand", "manufacturer", "mfg"))), None)
                title_col = next((v for k, v in cols.items() if any(t in k for t in ("title", "product_title", "description", "name"))), None)
                url_col = next((v for k, v in cols.items() if k in ("direct_url", "source_url", "product_url", "url")), None)

                if not cost_col:
                    continue

                for _, row in df.iterrows():
                    raw_val = row.get(cost_col)
                    if pd.isna(raw_val):
                        continue
                    try:
                        cost = float(str(raw_val).replace("$", "").replace(",", "").strip())
                    except ValueError:
                        continue
                    if cost <= 0.10:
                        continue

                    brand_clean = clean_brand_name(str(row.get(brand_col, vendor_name))) if brand_col else clean_brand_name(vendor_name)
                    dist_title = str(row.get(title_col, "")).strip() if title_col else ""
                    direct_url = str(row.get(url_col, "")).strip() if (url_col and pd.notna(row.get(url_col))) else ""
                    entry = {
                        "vendor": vendor_name,
                        "tier": tier,
                        "unit_cost": cost,
                        "brand": brand_clean,
                        "dist_title": dist_title,
                        "direct_url": direct_url,
                    }

                    if upc_col and pd.notna(row.get(upc_col)):
                        norm = normalize_barcode(row[upc_col])
                        if norm and (norm not in self.catalog_barcodes or cost < self.catalog_barcodes[norm]["unit_cost"]):
                            self.catalog_barcodes[norm] = entry

                    if sku_col and pd.notna(row.get(sku_col)):
                        sku_raw = str(row.get(sku_col, "")).strip().upper()
                        root_val = extract_root_mpn(sku_raw)
                        if root_val and len(root_val) >= 4 and brand_clean:
                            m_key = f"{brand_clean}:{root_val}"
                            if m_key not in self.catalog_brand_mpns or cost < self.catalog_brand_mpns[m_key]["unit_cost"]:
                                self.catalog_brand_mpns[m_key] = entry

            except Exception as e:
                logger.error(f"Catalog ingest error on {cat_file.name}: {e}")

        logger.info(f"Recursive Index ready: {len(self.catalog_barcodes):,} barcodes | {len(self.catalog_brand_mpns):,} brand-coupled MPNs.")

    def match(self, codes: List[str], brand: str, part_num: str) -> Optional[Dict[str, Any]]:
        for c in codes:
            norm = normalize_barcode(c)
            if norm and norm in self.catalog_barcodes:
                return self.catalog_barcodes[norm]

        b = clean_brand_name(brand)
        root_p = extract_root_mpn(part_num)
        if b and root_p and len(root_p) >= 4:
            key = f"{b}:{root_p}"
            if key in self.catalog_brand_mpns:
                return self.catalog_brand_mpns[key]

        return None


class ReverseAmazonHunter:
    def __init__(self):
        self.db = DatabaseManager()
        self.catalog = IndustrialCatalogEngine(self.db)
        self.catalog.build_index()
        self.blocked_brands: Set[str] = set()
        self.blocked_multi_word: List[str] = []
        self._load_blocklist()

    def _load_blocklist(self):
        if PRIMARY_IP_FILE.exists():
            try:
                raw = json.loads(PRIMARY_IP_FILE.read_text(encoding="utf-8"))
                brand_list: List[str] = []
                if isinstance(raw, list):
                    brand_list = [b for b in raw if isinstance(b, str) and b]
                elif isinstance(raw, dict):
                    brand_list.extend([b for b in raw.get("permanent_blocks", []) if b])
                    for entry in raw.get("blocked_brands", raw.get("brands", [])):
                        if isinstance(entry, str) and entry:
                            brand_list.append(entry)
                        elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                            brand_list.append(entry.get("brand", ""))
                self.blocked_brands = {norm_unicode_upper(b) for b in brand_list if b} - MEDIA_CATEGORY_GATED_BRANDS
                self.blocked_multi_word = [b for b in sorted(self.blocked_brands) if len(b) >= 4]
                logger.info(f"Loaded {len(self.blocked_brands)} restricted brands into hunter pre-filter.")
            except Exception as e:
                logger.error(f"Failed loading IP blocklist: {e}")

    def is_brand_blocked(self, brand: str) -> bool:
        """v20.31: Exact brand or word-boundary regex match on normalized brand only."""
        b = norm_unicode_upper(brand)
        if not b or len(b) < 3:
            return True
        if b in MEDIA_CATEGORY_GATED_BRANDS:
            return False
        if b in self.blocked_brands:
            return True
        normalized = re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9\s&'-]", " ", b)).strip()
        if normalized in self.blocked_brands:
            return True
        return any(
            re.search(rf"\b{re.escape(entry)}\b", normalized)
            for entry in self.blocked_multi_word
        )

    def _wait_for_keepa_tokens(self, resp_json: dict, min_tokens: int = 25):
        tokens_left = resp_json.get("tokensLeft")
        refill_in_ms = resp_json.get("refillIn") or 60000
        if tokens_left is not None and int(tokens_left) < min_tokens:
            sleep_sec = max(10.0, min(90.0, (float(refill_in_ms) / 1000.0) + 5.0))
            logger.info(f"Keepa tokens low ({tokens_left} < {min_tokens}). Sleeping {sleep_sec:.1f}s for token refill...")
            time.sleep(sleep_sec)

    def evaluate_product(self, product: Dict[str, Any], sector_id: int) -> Optional[Dict[str, Any]]:
        asin = product.get("asin", "")
        title = product.get("title") or ""
        brand = (product.get("brand") or "").strip()
        is_hazmat = bool(product.get("isHazMat", False) or product.get("dangerousGoods", False))

        if not brand or self.is_brand_blocked(brand):
            self.db.cache_candidate(asin, {"title": title, "brand": brand}, "BLOCKED_IP_BRAND", f"Brand '{brand}' on {len(self.blocked_brands)}-Brand Blocklist")
            return None

        if DATED_RE.search(title):
            return None

        if HIGH_RETURN_TITLE_RE.search(title):
            self.db.cache_candidate(asin, {"title": title, "brand": brand}, "HIGH_RETURN_CATEGORY", "Apparel/Footwear/Decor high-return item")
            return None

        if OVERSIZE_HEAVY_RE.search(title):
            self.db.cache_candidate(asin, {"title": title, "brand": brand}, "OVERWEIGHT", "Heavy/oversize keyword filter")
            return None

        stats = product.get("stats") or {}
        current_prices = stats.get("current") or []
        avg90_prices = stats.get("avg90") or []

        rating_val = current_prices[16] / 10.0 if len(current_prices) > 16 and current_prices[16] and current_prices[16] > 0 else 4.0
        if rating_val < MIN_REVIEW_RATING:
            return None

        keepa_monthly_sold = int(product.get("monthlySold") or 0)
        drops_90 = int(stats.get("salesRankDrops90") or 0)
        drops_30 = int(stats.get("salesRankDrops30") or 0)
        current_bsr = current_prices[3] if len(current_prices) > 3 and current_prices[3] and current_prices[3] > 0 else (avg90_prices[3] if len(avg90_prices) > 3 else 0)

        if keepa_monthly_sold > 0:
            monthly_units = keepa_monthly_sold
        elif drops_90 > 0:
            monthly_units = max(1, round((drops_90 / 3.0) * 1.15))
        else:
            monthly_units = calculate_continuous_velocity(
                sales_rank=current_bsr,
                drops_30=drops_30,
                drops_90=drops_90,
                monthly_sold=keepa_monthly_sold,
            )

        if monthly_units < 25:
            return None

        pkg_weight_g = product.get("packageWeight") or product.get("itemWeight") or 0
        weight_lbs = round(pkg_weight_g / 453.592, 2)
        dims_in = sorted(
            [
                round((product.get("packageLength") or 0) / 25.4, 2),
                round((product.get("packageWidth") or 0) / 25.4, 2),
                round((product.get("packageHeight") or 0) / 25.4, 2),
            ],
            reverse=True,
        )
        max_dim_in = dims_in[0]

        if (
            weight_lbs > STRICT_MAX_WEIGHT_LBS
            or dims_in[0] > STRICT_MAX_LONGEST_IN
            or dims_in[1] > STRICT_MAX_MEDIAN_IN
            or dims_in[2] > STRICT_MAX_SHORTEST_IN
        ):
            self.db.cache_candidate(
                asin,
                {"title": title, "brand": brand, "weight_lbs": weight_lbs, "max_dim_in": max_dim_in},
                "OVERWEIGHT",
                f"Exceeds 10lb / standard-size ({weight_lbs}lb, {dims_in[0]}x{dims_in[1]}x{dims_in[2]}in)",
            )
            return None

        curr_bb_cents = current_prices[18] if len(current_prices) > 18 and current_prices[18] and current_prices[18] > 0 else 0
        avg90_bb_cents = avg90_prices[18] if len(avg90_prices) > 18 and avg90_prices[18] and avg90_prices[18] > 0 else 0
        lowest_fba_cents = current_prices[10] if len(current_prices) > 10 and current_prices[10] and current_prices[10] > 0 else 0
        lowest_fbm_cents = current_prices[7] if len(current_prices) > 7 and current_prices[7] and current_prices[7] > 0 else 0

        current_bb = round(curr_bb_cents / 100.0, 2)
        avg90_bb = round(avg90_bb_cents / 100.0, 2)
        lowest_fba = round(lowest_fba_cents / 100.0, 2)
        lowest_fbm = round(lowest_fbm_cents / 100.0, 2)

        offers = product.get("offers") or []
        new_offers = [o for o in offers if o.get("condition") == 1]
        offers_fba = sum(1 for o in new_offers if o.get("isFBA"))
        fba_stat = int(stats.get("offerCountFBA") or 0)
        competitive_fba = max(fba_stat, offers_fba)

        total_new_stat = current_prices[11] if len(current_prices) > 11 and current_prices[11] and current_prices[11] > 0 else 0
        total_sellers = max(total_new_stat, len(new_offers), competitive_fba)

        brand_clean_upper = clean_brand_name(brand)
        for o in new_offers:
            seller_name = clean_brand_name(str(o.get("sellerName") or ""))
            if seller_name and brand_clean_upper and (seller_name == brand_clean_upper or brand_clean_upper in seller_name):
                self.db.cache_candidate(asin, {"title": title, "brand": brand}, "PRIVATE_LABEL_TRAP", f"Manufacturer/Brand Owner selling directly ({seller_name})")
                return None

        amazon_pack_qty = parse_pack_quantity(title, product)
        if amazon_pack_qty > 48:
            self.db.cache_candidate(asin, {"title": title, "brand": brand}, "STRUCTURAL_REJECT", f"Pack qty {amazon_pack_qty} exceeds 48-unit ceiling")
            return None

        total_pack_weight_lbs = round(weight_lbs * amazon_pack_qty, 2)
        if total_pack_weight_lbs > STRICT_MAX_WEIGHT_LBS:
            self.db.cache_candidate(
                asin,
                {"title": title, "brand": brand, "weight_lbs": total_pack_weight_lbs, "max_dim_in": max_dim_in},
                "OVERWEIGHT",
                f"Multipack weight {total_pack_weight_lbs}lb > {STRICT_MAX_WEIGHT_LBS}lb",
            )
            return None

        upc_list = product.get("upcList") or []
        ean_list = product.get("eanList") or []
        codes = list(set([str(c) for c in (upc_list + ean_list) if c]))
        primary_upc = codes[0] if codes else ""
        part_num = product.get("model") or product.get("partNumber") or ""

        cat_match = self.catalog.match(codes=codes, brand=brand, part_num=part_num)
        is_multipack_loophole = bool(cat_match) and (amazon_pack_qty >= 2)

        is_bb_safe, buy_box_price, tier_or_reason = validate_real_buybox_and_brand_safety(
            current_bb=current_bb,
            avg90_bb=avg90_bb,
            lowest_fba=lowest_fba,
            lowest_fbm=lowest_fbm,
            fba_sellers=competitive_fba,
            total_sellers=total_sellers,
            brand=brand,
            monthly_units=monthly_units,
            is_multipack=is_multipack_loophole,
        )
        if not is_bb_safe or buy_box_price < 13.50:
            self.db.cache_candidate(asin, {"title": title, "brand": brand, "current_bb": current_bb, "avg90_bb": avg90_bb, "num_sellers": total_sellers}, "PRIVATE_LABEL_TRAP", tier_or_reason)
            return None

        s_meta = SECTOR_DEFINITIONS.get(sector_id, {"ref_fee": 0.15, "name": "Commercial Wholesale"})
        referral_fee = round(buy_box_price * s_meta["ref_fee"], 2)

        fba_fees_obj = product.get("fbaFees") or {}
        base_fba = round(float(fba_fees_obj.get("pickAndPackFee") or 0) / 100.0, 2)
        if base_fba <= 1.0:
            base_fba = round(3.86 + (total_pack_weight_lbs * 0.45), 2)
        surcharge_35 = round(base_fba * 0.035, 2)
        sub15_fee = 0.38 if buy_box_price < 15.0 else 0.0
        fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

        base_meta = {
            "title": title, "brand": brand, "category_id": sector_id,
            "upc": primary_upc, "mpn": str(part_num), "sales_rank": current_bsr,
            "is_hazmat": is_hazmat, "monthly_sold": monthly_units,
            "drops_90": drops_90, "avg90_bb": avg90_bb, "current_bb": current_bb,
            "weight_lbs": total_pack_weight_lbs, "max_dim_in": max_dim_in,
            "referral_pct": s_meta["ref_fee"], "fba_fee": fba_fee,
            "num_sellers": total_sellers, "competitive_fba": competitive_fba, "amazon_pack_qty": amazon_pack_qty,
        }

        if not cat_match:
            self.db.cache_candidate(asin, base_meta, "UNMAPPED_CANDIDATE", "Awaiting catalog UPC/MPN match")
            return None

        wholesale_cost = round(cat_match["unit_cost"] * amazon_pack_qty, 2)
        vendor = cat_match["vendor"]
        dist_title = cat_match.get("dist_title", "")
        direct_url = cat_match.get("direct_url", "")
        base_meta["wholesale_cost"] = wholesale_cost
        base_meta["matched_vendor"] = vendor

        mismatch, mismatch_reason = is_accessory_mismatch(title, dist_title, wholesale_cost, buy_box_price)
        if mismatch:
            self.db.cache_candidate(asin, base_meta, "STRUCTURAL_REJECT", mismatch_reason)
            return None

        if wholesale_cost < STRICT_MIN_WHOLESALE_COST or wholesale_cost > STRICT_MAX_WHOLESALE_COST:
            self.db.cache_candidate(asin, base_meta, "FILTERED", f"Cost ${wholesale_cost} out of bounds")
            return None

        days_to_fba = estimate_days_to_fba(brand, is_hazmat=is_hazmat, pack_qty=amazon_pack_qty)
        if days_to_fba > MAX_DAYS_TO_FBA:
            self.db.cache_candidate(asin, base_meta, "FILTERED", f"Days to FBA ({days_to_fba}d) exceeds {MAX_DAYS_TO_FBA}d ceiling")
            return None

        eff_comp = competitive_fba if competitive_fba > 0 else max(1, round(total_sellers * 0.45))
        effective_share_velocity = max(1, round(monthly_units / (eff_comp + 1)))

        logistics = get_logistics_profile(vendor)
        multipack_prep_buffer = 0.75 if is_multipack_loophole else 0.00
        prep_base = logistics["prep_base"] + (0.60 if is_hazmat else 0.0) + multipack_prep_buffer
        inbound_freight = round(total_pack_weight_lbs * (logistics["freight_per_lb"] + (0.20 if is_hazmat else 0.0)), 2)
        total_prep = round(prep_base + inbound_freight + 0.27, 2)

        total_overhead = referral_fee + fba_fee + total_prep + round(buy_box_price * 0.03, 2)
        net_profit = round(buy_box_price - (wholesale_cost + total_overhead), 2)
        landed_cost = wholesale_cost + total_prep
        roi_percent = round((net_profit / landed_cost) * 100.0, 1) if landed_cost > 0 else 0.0

        profit_floor = 2.25 if is_multipack_loophole else 3.00
        min_pool_required = 180.0 if is_multipack_loophole else 250.0
        if net_profit < profit_floor or roi_percent < 18.0:
            self.db.cache_candidate(asin, base_meta, "FILTERED", f"Net ${net_profit:.2f} < ${profit_floor:.2f} or ROI {roi_percent}% < 18%")
            return None

        monthly_profit_pool = round(effective_share_velocity * net_profit, 2)
        if monthly_profit_pool < min_pool_required:
            self.db.cache_candidate(asin, base_meta, "FILTERED", f"Pool ${monthly_profit_pool:.2f} < ${min_pool_required:.2f}/mo requirement")
            return None

        self.db.cache_candidate(asin, base_meta, "APPROVED", "Verified wholesale match")
        is_media_gated = norm_unicode_upper(brand) in MEDIA_CATEGORY_GATED_BRANDS
        confidence_tier = (
            "[MEDIA CATEGORY GATE — MUSIC/DVD]" if is_media_gated else (
                "[VERIFIED MULTIPACK LOOPHOLE]" if is_multipack_loophole else (
                    "[0-FBA PRIME STEAL]" if competitive_fba == 0 else "[VERIFIED WHOLESALE]"
                )
            )
        )
        suggested_order = max(12, int(effective_share_velocity * 0.5))
        notes = f"Pool: ${monthly_profit_pool:.2f}/mo | Pack: {amazon_pack_qty}x | FBA: {competitive_fba} / Total: {total_sellers}"
        if direct_url:
            notes += f" | {direct_url}"

        return {
            "asin": asin, "title": title, "brand": brand,
            "vendor": vendor, "prep_hub": "Bundle Poly-Bag + FNSKU" if is_multipack_loophole else logistics["facility"],
            "confidence_tier": confidence_tier, "sales_rank": current_bsr,
            "buy_box_price": buy_box_price, "current_bb": current_bb, "avg90_bb": avg90_bb,
            "lowest_fbm_price": lowest_fbm, "wholesale_cost": landed_cost,
            "max_allowable_buy_cost": round(buy_box_price - total_overhead - profit_floor, 2),
            "net_profit": net_profit, "roi_percent": roi_percent, "profit_floor": profit_floor,
            "req_roi": 18.0, "profit_per_dollar": round(net_profit / max(0.01, landed_cost), 2),
            "suggested_order_size": suggested_order, "expected_order_profit": round(net_profit * suggested_order, 2),
            "monthly_profit_pool": monthly_profit_pool,
            "monthly_units": monthly_units, "our_share_velocity": int(effective_share_velocity),
            "competitive_fba": competitive_fba, "total_sellers": total_sellers,
            "drops_90": drops_90, "pack_count": amazon_pack_qty,
            "days_to_fba": days_to_fba, "is_hazmat": is_hazmat, "weight_lbs": total_pack_weight_lbs,
            "direct_url": direct_url,
            "order_url": f"https://www.amazon.com/dp/{asin}",
            "seller_check_url": f"https://sellercentral.amazon.com/product-search/search?q={asin}",
            "seller_approval_url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
            "notes": notes,
            "status": "ACTIVE",
        }

    def push_deal(self, deal: Dict[str, Any]):
        self.db.record_deal(deal)

        if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
            title_esc = html.escape(deal["title"][:45])
            brand_esc = html.escape(deal["brand"])
            vendor_esc = html.escape(deal["vendor"])
            hazmat_tag = "⚠️ <b>HAZMAT</b> | " if deal.get("is_hazmat") else ""
            steal_tag = f"📦 <b>MULTIPACK LOOPHOLE ({deal['pack_count']}x Bundle)</b>\n" if deal["pack_count"] >= 2 else (
                f"🏆 <b>0-FBA BUY BOX STEAL ({deal['total_sellers']} FBM Sellers)</b>\n" if deal["competitive_fba"] == 0 else ""
            )

            msg = (
                f"💎 <b>VERIFIED WHOLESALE DEAL</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"{steal_tag}"
                f"📦 <a href=\"{deal['order_url']}\">{title_esc}</a>\n"
                f"🏷 <b>Brand:</b> <code>{brand_esc}</code> | <b>ASIN:</b> <code>{deal['asin']}</code>\n"
                f"🏢 <b>Vendor:</b> {vendor_esc} ({deal['prep_hub']})\n"
                f"⚡ {hazmat_tag}<b>Pack:</b> {deal['pack_count']}x | <b>Days:</b> {deal['days_to_fba']}d | <b>Weight:</b> {deal['weight_lbs']} lbs\n"
                f"📈 <b>True Velocity:</b> <b>{deal['monthly_units']} u/mo</b> | <b>Share:</b> {deal['our_share_velocity']} u/mo\n"
                f"👥 <b>FBA Sellers:</b> {deal['competitive_fba']} (Total: {deal['total_sellers']}) | <b>BSR:</b> #{deal['sales_rank']:,}\n"
                f"💰 <b>Target Price:</b> ${deal['buy_box_price']:.2f} | <b>Landed COGS:</b> ${deal['wholesale_cost']:.2f}\n"
                f"🚀 <b>Net Profit:</b> <b>${deal['net_profit']:.2f} / unit</b> ({deal['roi_percent']}% ROI)\n"
                f"🏊 <b>Monthly Pool:</b> <b>${deal['monthly_profit_pool']:.2f} / mo</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━"
            )

            try:
                requests.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                    json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML", "disable_web_page_preview": True},
                    timeout=8,
                )
            except Exception as e:
                logger.warning(f"Telegram dispatch error: {e}")

        webhook_url = get_verified_webhook_url()
        if webhook_url:
            try:
                s_lock = open(WEBHOOK_LOCK, "w")
                fcntl.flock(s_lock, fcntl.LOCK_EX)
                try:
                    payload = {
                        "action": "ADD_BUY_LEAD",
                        "preserve_formulas": True,
                        "preserve_tab_order": True,
                        "asin": deal["asin"],
                        "title": deal["title"],
                        "brand": deal["brand"],
                        "confidence_tier": deal["confidence_tier"],
                        "vendor": deal["vendor"],
                        "prep_center": deal["prep_hub"],
                        "sales_rank": deal["sales_rank"],
                        "monthly_velocity": deal["monthly_units"],
                        "competitive_fba": deal["competitive_fba"],
                        "total_sellers": deal["total_sellers"],
                        "our_share_velocity": deal["our_share_velocity"],
                        "pack_count": deal["pack_count"],
                        "days_to_fba": deal["days_to_fba"],
                        "buy_box_price": deal["buy_box_price"],
                        "current_bb": deal["current_bb"],
                        "avg90_bb": deal["avg90_bb"],
                        "lowest_fbm_price": deal["lowest_fbm_price"],
                        "wholesale_cost": deal["wholesale_cost"],
                        "landed_bundle_cogs": deal["wholesale_cost"],
                        "net_profit": deal["net_profit"],
                        "roi_percent": deal["roi_percent"],
                        "suggested_order_size": deal["suggested_order_size"],
                        "monthly_profit_pool": deal["monthly_profit_pool"],
                        "is_hazmat": "YES" if deal.get("is_hazmat") else "NO",
                        "direct_url": deal.get("direct_url", ""),
                        "order_url": deal["order_url"],
                        "seller_check_url": deal["seller_check_url"],
                        "seller_approval_url": deal["seller_approval_url"],
                        "notes": deal.get("notes", ""),
                        "status": "ACTIVE",
                    }
                    requests.post(webhook_url, json=payload, timeout=20, allow_redirects=True)
                finally:
                    fcntl.flock(s_lock, fcntl.LOCK_UN)
                    s_lock.close()
            except Exception as e:
                logger.debug(f"Sheet dispatch error: {e}")

    def fetch_product_batch(self, asins: List[str]) -> List[Dict[str, Any]]:
        _respect_priority_catalog_gate()
        clean = [a.strip().upper() for a in asins if a and len(a.strip()) == 10 and self.db.should_evaluate(a.strip())]
        if not clean:
            return []
        batch = clean[:15]
        try:
            r = requests.get(
                "https://api.keepa.com/product",
                params={"key": KEEPA_API_KEY, "domain": "1", "asin": ",".join(batch), "stats": "180", "offers": "20"},
                timeout=45,
            )
            if r.status_code == 200:
                payload = r.json()
                self._wait_for_keepa_tokens(payload, min_tokens=25)
                return payload.get("products", [])
            elif r.status_code == 429:
                logger.warning("Keepa HTTP 429 rate limit hit. Sleeping 65s for token refill...")
                time.sleep(65)
        except Exception as e:
            logger.error(f"Keepa fetch batch error: {e}")
        return []

    def run_sweep(self):
        _respect_priority_catalog_gate()
        if ENABLE_AUTO_KEEP_FINDERS:
            finder_stamp = DATA_DIR / "last_keepa_finders_run.txt"
            now_ts = int(time.time())
            last_run = int(finder_stamp.read_text().strip()) if finder_stamp.exists() and finder_stamp.read_text().strip().isdigit() else 0
            if now_ts - last_run >= 86400:
                finder_stamp.write_text(str(now_ts))
                cmd = (
                    "python3 -u /app/tools/scrape_ferguson_deals.py --pages 2 >> /tmp/ferguson.log 2>&1; "
                    "sleep 15; python3 -u /app/tools/scrape_prime_national.py --pages 2 >> /tmp/prime_national.log 2>&1; "
                    "sleep 15; python3 -u /app/tools/ingest_contarmarket_catalog.py >> /tmp/contarmarket.log 2>&1"
                )
                subprocess.Popen(["bash", "-c", cmd])

        logger.info("Executing 8-slice expanded sweep across 22 low-return categories (BSR 500–2.5M | 0–4 FBA | <= 10.0 lbs standard-size)...")
        if not KEEPA_API_KEY:
            logger.warning("No KEEPA_API_KEY configured.")
            return

        with closing(self.db.get_connection()) as conn:
            cur = conn.cursor()
            for slice_idx, slice_cfg in enumerate(SEARCH_SLICES):
                for sector_id in list(SECTOR_DEFINITIONS.keys()):
                    _respect_priority_catalog_gate()
                    slice_key = f"{sector_id}:{slice_idx}"
                    cur.execute("SELECT current_page FROM search_cursors WHERE slice_id = ?", (slice_key,))
                    row = cur.fetchone()
                    page = row["current_page"] if row else 0

                    if page >= MAX_SEARCH_PAGE_DEPTH:
                        page = 0

                    selection: Dict[str, Any] = {
                        "current_COUNT_NEW_gte": slice_cfg["min_sellers"],
                        "current_COUNT_NEW_lte": slice_cfg["max_sellers"],
                        "offerCountFBA_lte": slice_cfg.get("max_fba", 4),
                        "buyBoxIsAmazon": False,
                        "current_BUY_BOX_SHIPPING_gte": int(slice_cfg["price_min"] * 100),
                        "current_BUY_BOX_SHIPPING_lte": int(slice_cfg["price_max"] * 100),
                        "sort": [[slice_cfg["sort"], "asc" if slice_cfg["asc"] else "desc"]],
                        "perPage": 100,
                        "page": page,
                    }
                    if slice_cfg.get("title_kw"):
                        selection["title"] = slice_cfg["title_kw"]

                    s_def = SECTOR_DEFINITIONS.get(sector_id, {"is_root": True})
                    if s_def["is_root"]:
                        selection["rootCategory"] = [sector_id]
                    else:
                        selection["categories_include"] = [sector_id]

                    try:
                        res = requests.post(
                            "https://api.keepa.com/query",
                            data={"key": KEEPA_API_KEY, "domain": 1, "selection": json.dumps(selection)},
                            timeout=30,
                        )
                        if res.status_code == 429:
                            logger.warning("Keepa /query HTTP 429 rate limit hit. Sleeping 65s...")
                            time.sleep(65)
                            continue
                        if res.status_code != 200:
                            continue
                        q_json = res.json()
                        self._wait_for_keepa_tokens(q_json, min_tokens=25)
                        asins = q_json.get("asinList", [])

                        if not asins:
                            cur.execute("INSERT OR REPLACE INTO search_cursors (slice_id, current_page, total_discovered, last_updated) VALUES (?, 0, 0, ?)", (slice_key, int(time.time())))
                            conn.commit()
                            continue

                        prods = self.fetch_product_batch(asins)
                        for p in prods:
                            deal = self.evaluate_product(p, sector_id)
                            if deal:
                                logger.info(f"💎 DEAL DISCOVERED: {deal['asin']} - {deal['brand']} ({deal['pack_count']}x) | {deal['vendor']} | Pool: ${deal['monthly_profit_pool']}/mo")
                                self.push_deal(deal)

                        cur.execute("INSERT OR REPLACE INTO search_cursors (slice_id, current_page, total_discovered, last_updated) VALUES (?, ?, ?, ?)", (slice_key, page + 1, len(asins), int(time.time())))
                        conn.commit()
                    except Exception as e:
                        logger.debug(f"Slice query error: {e}")

        backlog_script = ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"
        if backlog_script.exists():
            try:
                subprocess.Popen([sys.executable, "-u", str(backlog_script), "--batch-size", "40", "--max-modeled", str(MAX_SHEET_BACKLOG_MODELED)])
            except Exception as exc:
                logger.debug(f"Post-sweep backlog sync notice: {exc}")

    def start(self):
        logger.info("Hunter Engine v20.31 Active — Safe Upsert + Word-Boundary Blocklist + Auto-Finder Gate.")
        while True:
            try:
                self.run_sweep()
                time.sleep(10)
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.critical(f"Daemon fatal loop error: {e}")
                time.sleep(15)


if __name__ == "__main__":
    _lock = acquire_singleton_lock()
    hunter = ReverseAmazonHunter()
    hunter.start()
