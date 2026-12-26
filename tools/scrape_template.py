#!/usr/bin/env python3
"""
tools/scrape_template.py (v3.10 — Word-Boundary Blocklist + Parquet Hygiene + Explicit --run-pipeline)
------------------------------------------------------------------------------------------------------
Standardized template for newly approved wholesale/B2B distributor scrapers:
- Reads vendor-specific <VENDOR>_USER / <VENDOR>_PASS first, with shared global
  DISTRIBUTOR_USER / DISTRIBUTOR_PASS fallback.
- Provides `get_playwright_proxy()` for optional `RESIDENTIAL_PROXY` / `PLAYWRIGHT_PROXY`
  support and a `REQUIRES_RESIDENTIAL_PROXY` flag to skip Akamai/Imperva-blocked portals.
- Built-in ingest hygiene: `html.unescape()`, shipping-warning stripping, trailing `(MPN)`
  extraction from titles, tuple/regex MPN prefix stripping, and 12/13/14-digit UPC normalization.
- Policy split:
  - BCI: requires a valid UPC/GTIN (`UPC_REQUIRED_VENDORS`).
  - All other distributors: UPC is a bonus (`HAS_UPC`), NOT a requirement — rows pass via MPN/SKU (`ORDER_BY_MPN`).
- Permanently blocks ZORO and MIDLAND METAL from running through the template.
- Uses shared `tools/keepa_client.py` (`KeepaClient` v2.0, `min_tokens_floor=5`, `pace_sleep_sec=15`)
  and `yield_if_catalog_priority` to respect `/tmp/keepa_catalog_priority.lock`.
- Enforces NFD-normalized IP blocklist with exact/word-boundary regex matching (`is_blocked()`).
- Writes normalized CSV and Parquet files (`<Vendor>_Catalog.csv`, `<canonical_stem>_normalized.csv/.parquet`)
  to `incoming/` and `indexed/` with canonical `mpn_clean`, `upc_gtin14`, `unit_cost`, `pack_qty`, and `order_method`.
- v3.10: Upgrades `is_blocked()` to word-boundary regex and guards Parquet merge against legacy rows.
- v3.9: Enforces canonical Parquet stems to prevent duplicate short-name files in `indexed/`.
- v3.9: Only chains `spapi_upc_matcher.py` / `auto_cross_catalog_matcher_daemon.py` / sheet sync
  when `--run-pipeline` is explicitly passed (prevents accidental Keepa token contention).
- Auto-sanitizes existing `NORM_PQ` MPNs on startup so historical rows stay clean.
- Registers every SKU into SQLite `catalog_ingest_queue` (WAL + 60s busy_timeout + ISO-8601 UTC).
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
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlparse

import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from tools.keepa_client import KeepaClient, KeepaRateLimitError

try:
    from tools.keepa_priority import yield_if_catalog_priority
except Exception:
    def yield_if_catalog_priority(_logger=None):
        return None

# --- DISTRIBUTOR-SPECIFIC CONSTANTS (Customize per new distributor) ---
VENDOR_NAME = "NEW DISTRIBUTOR"      # Always UPPERCASE canonical name for DB consistency
VENDOR_DISPLAY = "New Distributor"
VENDOR_PREFIX = "NEWDIST"
BASE_URL = "https://www.example-distributor.com"
LOGIN_URL = f"{BASE_URL}/login"
CATALOG_FILENAME = "New_Distributor_Catalog.csv"
REQUIRES_RESIDENTIAL_PROXY = False   # Set True for Akamai/Imperva-blocked distributors
STRIP_MPN_PREFIXES: Tuple[str, ...] = ()  # e.g. ("AH", "ALC", "JBT")
STRIP_MPN_PREFIX_REGEX: str = ""          # e.g. r"^JB[A-Z]{3}" for distributors like JB Tools

EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND")
UPC_REQUIRED_VENDORS: Set[str] = {"BCI"}

CANONICAL_STEM_MAP: Dict[str, str] = {
    "atlantic": "atlantic_spice",
    "jb": "jb_tools",
    "global": "global_industrial",
    "lollicup": "lollicupstore",
    "motion": "motion_industries",
}
CANONICAL_STEM = CANONICAL_STEM_MAP.get(VENDOR_PREFIX.lower(), VENDOR_PREFIX.lower())

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [%(levelname)s] {VENDOR_PREFIX}Scraper: %(message)s",
)
logger = logging.getLogger(f"{VENDOR_PREFIX}Scraper")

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

OUT_CSV = INCOMING_DIR / CATALOG_FILENAME
INDEXED_CSV = INDEXED_DIR / CATALOG_FILENAME
NORM_CSV = INDEXED_DIR / f"{CANONICAL_STEM}_normalized.csv"
NORM_PQ = INDEXED_DIR / f"{CANONICAL_STEM}_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path(f"/tmp/scrape_{CANONICAL_STEM}.lock")
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def get_playwright_proxy() -> Optional[Dict[str, str]]:
    """
    Parses RESIDENTIAL_PROXY (or PLAYWRIGHT_PROXY) into Playwright's
    required {'server', 'username', 'password'} dictionary.
    """
    raw = (
        os.getenv("RESIDENTIAL_PROXY")
        or os.getenv("PLAYWRIGHT_PROXY")
        or ""
    ).strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"

    parsed = urlparse(raw)
    if not parsed.hostname or not parsed.port:
        logger.warning("Invalid RESIDENTIAL_PROXY format (expected http://[user:pass@]host:port)")
        return None

    proxy_cfg: Dict[str, str] = {
        "server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}",
    }
    if parsed.username and parsed.password:
        proxy_cfg["username"] = parsed.username
        proxy_cfg["password"] = parsed.password
    return proxy_cfg


def get_distributor_credentials(vendor_env_prefix: str = VENDOR_PREFIX) -> Tuple[str, str]:
    """
    Reads vendor-specific <VENDOR>_USER / <VENDOR>_PASS first,
    with optional fallback to shared global DISTRIBUTOR_USER / DISTRIBUTOR_PASS.
    """
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first(f"{vendor_env_prefix}_USER", f"{vendor_env_prefix}_EMAIL")
    pwd = first(f"{vendor_env_prefix}_PASS", f"{vendor_env_prefix}_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")

    return user, pwd


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def clean_mpn(mpn: str, title: str = "") -> str:
    """
    Extract real manufacturer MPN:
    1. Prefer an explicit trailing `(MPN)` in the product title.
    2. Apply optional `STRIP_MPN_PREFIX_REGEX` (e.g. `r'^JB[A-Z]{3}'`).
    3. Apply optional `STRIP_MPN_PREFIXES` tuple.
    """
    if title:
        m_title = re.search(r"\(([A-Za-z0-9\-]{3,20})\)\s*$", str(title).strip())
        if m_title:
            extracted = re.sub(r"[^A-Za-z0-9]", "", m_title.group(1)).upper()
            is_size = re.fullmatch(
                r"(?:PACK|PK|SET|CASE|BOX)(?:OF)?\d+|\d+(?:PACK|PK|CT|COUNT|PCS|PC|OZ|LBS?|ML|MM|CM|IN|FT|GAL|V|W)",
                extracted,
            )
            if any(c.isdigit() for c in extracted) and not is_size:
                return extracted

    m = str(mpn or "").strip().upper()
    if STRIP_MPN_PREFIX_REGEX:
        stripped = re.sub(STRIP_MPN_PREFIX_REGEX, "", m)
        if len(stripped) >= 3:
            return stripped

    for pfx in STRIP_MPN_PREFIXES:
        if m.startswith(pfx.upper()) and len(m) > len(pfx) + 3:
            m = m[len(pfx):]
            break
    return m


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
    """v3.10: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in (VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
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


def extract_pack_count(text: str) -> int:
    m = re.search(
        r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|ct|count|pcs|set|bundle)\b",
        text or "",
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2))
        if 1 <= val <= 48:
            return val
    return 1


def build_sku_record(
    brand: str,
    sku: str,
    mpn: str,
    title: str,
    raw_price: float,
    upc: str = "",
    pack_qty: int = 0,
    inbound_per_unit: float = 0.35,
    direct_url: str = "",
    price_basis: str = "unit",  # "unit": price of the item as sold; "case": price of pack_qty items
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    title_clean = clean_title(title)
    mpn_clean_raw = clean_mpn(mpn or sku_clean, title=title_clean)
    brand_clean = norm_brand(brand)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= raw_price <= 1500.0):
        return None
    if price_basis == "case" and pack_qty < 2:
        return None
    qty = max(1, pack_qty)
    unit_cogs = round((raw_price / qty if price_basis == "case" else raw_price) + inbound_per_unit, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_clean_raw)
    upc_norm = normalize_upc(upc)

    if upc_norm:
        order_method = "HAS_UPC"
    elif VENDOR_NAME.upper() in UPC_REQUIRED_VENDORS:
        order_method = "BCI_MISSING_UPC"
    else:
        order_method = "ORDER_BY_MPN"

    return {
        "vendor": VENDOR_NAME,
        "brand": brand_clean,
        "sku": sku_clean,
        "mpn": mpn_clean_raw,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc_norm,
        "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
        "gtin14": upc_norm.zfill(14) if upc_norm else "",
        "order_method": order_method,
        "title": title_clean[:180],
        "unit_cost": unit_cogs,
        "wholesale_cost": unit_cogs,
        "case_cost": round(raw_price, 2),
        "pack_qty": qty,
        "case_qty": qty,
        "in_stock": "YES",
        "direct_url": direct_url or BASE_URL,
    }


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
        mpn = clean_mpn(str(r.get("mpn") or "").strip().upper(), title=str(r.get("title") or ""))
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
            ON CONFLICT(vendor, gtin14) DO UPDATE SET
                wholesale_cost = excluded.wholesale_cost, pack_qty = excluded.pack_qty,
                title = excluded.title, direct_url = excluded.direct_url, updated_at = excluded.updated_at
        """, (
            VENDOR_NAME,
            gtin14,
            raw_upc,
            mpn,
            clean_title(r.get("title"))[:180],
            round(float(r["wholesale_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def harvest_catalog(blocked: Set[str], max_items: int = 0, inbound_per_unit: float = 0.35) -> List[Dict[str, Any]]:
    proxy_cfg = get_playwright_proxy()
    if REQUIRES_RESIDENTIAL_PROXY and not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info(
            "Skipping %s Playwright portal crawl: RESIDENTIAL_PROXY is not set. "
            "Set RESIDENTIAL_PROXY in Railway Variables or drop CSV into incoming/.",
            VENDOR_DISPLAY,
        )
        return []

    user, pwd = get_distributor_credentials(VENDOR_PREFIX)
    if not user or not pwd:
        raise RuntimeError(f"FAIL-CLOSED: Set {VENDOR_PREFIX}_USER/{VENDOR_PREFIX}_PASS (or DISTRIBUTOR_USER/PASS) in .env")

    # Implement authenticated Playwright/API storefront crawl for the specific distributor here.
    # Pass `proxy=proxy_cfg` into `p.chromium.launch(...)` when `proxy_cfg` is not None.
    # For any optional Keepa fallback lookup, call `yield_if_catalog_priority(logger)` first
    # and use `KeepaClient` (v2.0):
    if KEEPA_API_KEY:
        yield_if_catalog_priority(logger)
        _ = KeepaClient(
            api_key=KEEPA_API_KEY,
            max_retries=2,
            max_wait_sec=15,
            min_tokens_floor=5,
            pace_sleep_sec=15,
        )
    return []


def run_ingestion(
    max_items: int = 0,
    inbound_per_unit: float = 0.35,
    run_pipeline: bool = False,
    skip_pipeline: bool = False,
) -> int:
    if any(ex in VENDOR_NAME.upper() for ex in EXCLUDED_VENDORS):
        logger.info(f"Vendor {VENDOR_NAME} is permanently excluded; aborting.")
        return 0

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info(f"Another {VENDOR_PREFIX}Scraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        blocked = load_blocked_brands()

        # Auto-sanitize any existing normalized Parquet MPNs on startup
        sanitized_existing = 0
        if NORM_PQ.exists():
            try:
                old_pq = pd.read_parquet(NORM_PQ)
                if "mpn_clean" in old_pq.columns and "title" in old_pq.columns:
                    new_mpns = []
                    for _, row in old_pq.iterrows():
                        raw_m = str(row.get("clean_mpn") or row.get("mpn_clean") or row.get("mpn") or "")
                        cleaned_m = re.sub(r"[^A-Z0-9]", "", clean_mpn(raw_m, title=str(row.get("title") or "")))
                        if cleaned_m != raw_m.strip().upper():
                            sanitized_existing += 1
                        new_mpns.append(cleaned_m)
                    if sanitized_existing > 0:
                        old_pq["mpn_clean"] = new_mpns
                        old_pq["clean_mpn"] = new_mpns
                        old_pq.to_parquet(NORM_PQ, index=False)
                        old_pq.to_csv(NORM_CSV, index=False)
                        logger.info(f"Sanitized {sanitized_existing:,} existing MPNs in {NORM_PQ.name}.")
            except Exception as exc:
                logger.warning(f"Could not sanitize existing {NORM_PQ.name}: {exc}")

        try:
            records = harvest_catalog(blocked=blocked, max_items=max_items, inbound_per_unit=inbound_per_unit)
        except KeepaRateLimitError as exc:
            logger.warning(f"Keepa rate limit reached during {VENDOR_DISPLAY} harvest: {exc}")
            records = []

        if not records and sanitized_existing == 0:
            logger.warning(f"No valid IP-clean SKUs harvested for {VENDOR_DISPLAY}.")
            return 0

        if records:
            df_new = pd.DataFrame(records)
            dfs = [df_new]
            if NORM_PQ.exists():
                try:
                    old_df = pd.read_parquet(NORM_PQ)
                    if "mpn_clean" in old_df.columns and "title" in old_df.columns:
                        dfs.append(old_df)
                except Exception:
                    pass

            df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn_clean", "title"], keep="first")
            df.to_csv(OUT_CSV, index=False)
            shutil.copy2(OUT_CSV, INDEXED_CSV)
            df.to_csv(NORM_CSV, index=False)
            try:
                df.to_parquet(NORM_PQ, index=False)
            except Exception:
                pass

            enq = enqueue_to_sqlite(df.to_dict(orient="records"))
            has_any_upc = bool((df["upc"].astype(str).str.len() >= 11).any()) if "upc" in df.columns else False
            logger.info(
                f"Saved {len(df):,} {VENDOR_DISPLAY} SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} "
                f"(enqueued {enq:,} into SQLite queue | has_upcs={has_any_upc})."
            )
            total_out = len(df)
        else:
            has_any_upc = False
            total_out = sanitized_existing

        # v3.9+: Only run downstream matcher/daemon when explicitly requested via --run-pipeline
        if run_pipeline and not skip_pipeline:
            pipeline_cmds: List[List[str]] = []
            if has_any_upc:
                pipeline_cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                    "--vendors", VENDOR_NAME,
                    "--max-rows", "8500",
                ])
            pipeline_cmds.append([
                sys.executable,
                str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"),
                "--run-once",
            ])
            pipeline_cmds.append([
                sys.executable,
                str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"),
                "--batch-size", "75",
                "--max-modeled", "10500",
            ])
            for cmd in pipeline_cmds:
                if Path(cmd[1]).exists():
                    subprocess.run(cmd, check=False)

        return total_out
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=f"{VENDOR_DISPLAY} Catalog Scraper v3.10")
    parser.add_argument("--max-items", type=int, default=0, help="Max items to harvest (0 = full catalog)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Estimated inbound shipping/prep per unit")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher (if UPCs exist), daemon, and 75-row sheet sync")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape and enqueue to SQLite (skip matcher/sheet sync)")
    args = parser.parse_args()

    count = run_ingestion(
        max_items=args.max_items,
        inbound_per_unit=args.inbound_per_unit,
        run_pipeline=args.run_pipeline,
        skip_pipeline=args.skip_pipeline,
    )
    sys.exit(0 if count else 1)  # nothing harvested is a failure
