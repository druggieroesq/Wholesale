#!/usr/bin/env python3
"""
tools/scrape_weinersltd.py (v3.7 — Title MPN Extraction + Existing Parquet Sanitizer + Keepa Priority Lock)
------------------------------------------------------------------------------------------------------------
Standardized Weiner's Ltd (weinersltd.com) B2B wholesale scraper aligned with scrape_template.py v3.7:
- Reads `WEINERSLTD_USER` / `WEINERSLTD_PASS` first, with `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS` fallback.
- Optional `RESIDENTIAL_PROXY` / `PLAYWRIGHT_PROXY` support via `get_playwright_proxy()`.
- Authenticates via Shopify `/account/login` (or `/pages/account`) and harvests product JSON
  from `/products.json?limit=250&page=N` using the authenticated browser context.
- NEW in v3.7:
  - `clean_mpn(mpn, title="")` extracts trailing `(MPN)` from titles and supports regex/tuple prefix stripping.
  - Auto-sanitizes existing `weinersltd_normalized.parquet` MPNs on startup.
  - Exposes `yield_if_catalog_priority` cleanly for Keepa priority lock compliance.
- Policy split: UPC is a bonus (`HAS_UPC`); rows pass cleanly via MPN/SKU (`ORDER_BY_MPN`).
- Enforces NFD-normalized IP blocklist and writes normalized CSV/Parquet files
  (`WeinersLtd_Catalog.csv`, `weinersltd_normalized.csv/.parquet`) to `incoming/` and `indexed/`.
- Registers every SKU in SQLite `catalog_ingest_queue` and triggers `spapi_upc_matcher.py`
  ONLY when UPCs exist, then cross-catalog daemon and 75-row sheet sync.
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

try:
    from tools.keepa_priority import yield_if_catalog_priority
except Exception:
    def yield_if_catalog_priority(_logger=None):
        return None

# --- DISTRIBUTOR-SPECIFIC CONSTANTS ---
VENDOR_NAME = "WEINERS LTD"
VENDOR_DISPLAY = "Weiner's Ltd"
VENDOR_PREFIX = "WEINERSLTD"
BASE_URL = "https://weinersltd.com"
LOGIN_URL = f"{BASE_URL}/account/login"
ACCOUNT_URL = f"{BASE_URL}/pages/account"
CATALOG_FILENAME = "WeinersLtd_Catalog.csv"
REQUIRES_RESIDENTIAL_PROXY = False
STRIP_MPN_PREFIXES: Tuple[str, ...] = ()
STRIP_MPN_PREFIX_REGEX: str = ""

EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND")
UPC_REQUIRED_VENDORS: Set[str] = {"BCI"}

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
NORM_CSV = INDEXED_DIR / f"{VENDOR_PREFIX.lower()}_normalized.csv"
NORM_PQ = INDEXED_DIR / f"{VENDOR_PREFIX.lower()}_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path(f"/tmp/scrape_{VENDOR_PREFIX.lower()}.lock")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def get_playwright_proxy() -> Optional[Dict[str, str]]:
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
        return None
    proxy_cfg: Dict[str, str] = {
        "server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}",
    }
    if parsed.username and parsed.password:
        proxy_cfg["username"] = parsed.username
        proxy_cfg["password"] = parsed.password
    return proxy_cfg


def get_distributor_credentials(vendor_env_prefix: str = VENDOR_PREFIX) -> Tuple[str, str]:
    user = (
        os.getenv(f"{vendor_env_prefix}_USER")
        or os.getenv(f"{vendor_env_prefix}_EMAIL")
        or os.getenv("DISTRIBUTOR_USER")
        or os.getenv("DISTRIBUTOR_EMAIL")
        or ""
    ).strip().strip('"').strip("'")
    pwd = (
        os.getenv(f"{vendor_env_prefix}_PASS")
        or os.getenv(f"{vendor_env_prefix}_PASSWORD")
        or os.getenv("DISTRIBUTOR_PASS")
        or os.getenv("DISTRIBUTOR_PASSWORD")
        or ""
    ).strip().strip('"').strip("'")
    return user, pwd


def clean_title(text: Any) -> str:
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def clean_mpn(mpn: str, title: str = "") -> str:
    """
    Extract real manufacturer MPN:
    1. Prefer an explicit trailing `(MPN)` in the product title.
    2. Apply optional `STRIP_MPN_PREFIX_REGEX`.
    3. Apply optional `STRIP_MPN_PREFIXES` tuple.
    """
    if title:
        m_title = re.search(r"\(([A-Za-z0-9\-]{3,20})\)\s*$", str(title).strip())
        if m_title:
            extracted = re.sub(r"[^A-Za-z0-9]", "", m_title.group(1)).upper()
            if extracted:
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
    b = norm_brand(brand)
    if not b or b in (VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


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
    in_stock: str = "YES",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    title_clean = clean_title(title)
    mpn_clean_raw = clean_mpn(mpn or sku_clean, title=title_clean)
    brand_clean = norm_brand(brand)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= raw_price <= 1500.0):
        return None
    qty = pack_qty if pack_qty >= 1 else extract_pack_count(title_clean)
    unit_cogs = round((raw_price / qty) + inbound_per_unit, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_clean_raw)
    upc_norm = normalize_upc(upc)
    order_method = "HAS_UPC" if upc_norm else "ORDER_BY_MPN"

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
        "in_stock": in_stock,
        "direct_url": direct_url or BASE_URL,
    }


def harvest_catalog(
    blocked: Set[str],
    max_items: int = 0,
    inbound_per_unit: float = 0.35,
    max_pages: int = 40,
) -> List[Dict[str, Any]]:
    proxy_cfg = get_playwright_proxy()
    if REQUIRES_RESIDENTIAL_PROXY and not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info("Skipping Weiner's Ltd Playwright crawl: RESIDENTIAL_PROXY is not set.")
        return []

    user, pwd = get_distributor_credentials(VENDOR_PREFIX)
    if not user or not pwd:
        raise RuntimeError("FAIL-CLOSED: Set WEINERSLTD_USER/WEINERSLTD_PASS (or DISTRIBUTOR_USER/PASS) in .env")

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; skipping Weiner's Ltd crawl.")
        return []

    records: List[Dict[str, Any]] = []
    seen_skus: Set[str] = set()

    with sync_playwright() as p:
        launch_kwargs: Dict[str, Any] = {
            "headless": True,
            "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"],
        }
        if proxy_cfg:
            launch_kwargs["proxy"] = proxy_cfg
            logger.info("Routing Weiner's Ltd Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

        browser = p.chromium.launch(**launch_kwargs)
        ctx = browser.new_context(
            user_agent=HEADERS["User-Agent"],
            viewport={"width": 1366, "height": 900},
            locale="en-US",
        )
        ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
        page = ctx.new_page()

        try:
            # 1. Authenticate on Shopify login / account page
            for url in (LOGIN_URL, ACCOUNT_URL):
                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=35000)
                    page.wait_for_timeout(2000)
                    u_inp = page.locator(
                        "input[type='email']:visible, input[name='customer[email]']:visible, input[name*='email' i]:visible"
                    ).first
                    p_inp = page.locator(
                        "input[type='password']:visible, input[name='customer[password]']:visible"
                    ).first
                    if u_inp.count() > 0 and p_inp.count() > 0:
                        u_inp.fill(user, timeout=10000)
                        p_inp.fill(pwd, timeout=10000)
                        btn = page.locator("button[type='submit']:visible, input[type='submit']:visible").first
                        if btn.count() > 0:
                            btn.click(timeout=10000)
                        else:
                            page.keyboard.press("Enter")
                        page.wait_for_timeout(4500)
                        logger.info(f"Weiner's Ltd login submitted ({user}) via {url}.")
                        break
                except Exception:
                    continue

            # 2. Harvest Shopify products.json using authenticated browser session
            for pg_num in range(1, max_pages + 1):
                if max_items > 0 and len(records) >= max_items:
                    break
                api_url = f"{BASE_URL}/products.json?limit=250&page={pg_num}"
                try:
                    resp = ctx.request.get(api_url, timeout=30000)
                    if resp.status != 200:
                        logger.warning(f"Shopify products.json HTTP {resp.status} on page {pg_num}; stopping.")
                        break
                    data = resp.json()
                    products = data.get("products") or []
                    if not products:
                        break

                    page_hits = 0
                    for prod in products:
                        brand = str(prod.get("vendor") or "").strip()
                        if not brand or is_blocked(brand, blocked):
                            continue
                        base_title = clean_title(prod.get("title") or "")
                        handle = str(prod.get("handle") or "").strip()
                        prod_url = f"{BASE_URL}/products/{handle}" if handle else BASE_URL

                        for v in (prod.get("variants") or []):
                            sku = str(v.get("sku") or v.get("id") or "").strip().upper()
                            if not sku or sku in seen_skus:
                                continue
                            try:
                                raw_price = float(str(v.get("price") or 0).replace("$", "").replace(",", ""))
                            except ValueError:
                                continue
                            v_title = str(v.get("title") or "").strip()
                            full_title = (
                                base_title if not v_title or v_title.lower() == "default title"
                                else f"{base_title} - {v_title}"
                            )
                            upc = str(v.get("barcode") or "").strip()
                            in_stock = "YES" if v.get("available", True) else "NO"

                            rec = build_sku_record(
                                brand=brand,
                                sku=sku,
                                mpn=sku,
                                title=full_title,
                                raw_price=raw_price,
                                upc=upc,
                                inbound_per_unit=inbound_per_unit,
                                direct_url=prod_url,
                                in_stock=in_stock,
                            )
                            if rec:
                                seen_skus.add(sku)
                                records.append(rec)
                                page_hits += 1

                    logger.info(f"  [WEINERS LTD] Page {pg_num}: +{page_hits} SKUs (total={len(records):,})")
                    time.sleep(0.5)
                except Exception as exc:
                    logger.warning(f"Error fetching page {pg_num}: {exc}")
                    break
        finally:
            browser.close()

    return records[:max_items] if max_items > 0 else records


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
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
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


def run_ingestion(
    max_items: int = 0,
    max_pages: int = 40,
    inbound_per_unit: float = 0.35,
    run_pipeline: bool = False,
    skip_pipeline: bool = False,
) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WEINERSLTD scraper instance is already active; skipping.")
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

        records = harvest_catalog(
            blocked=blocked,
            max_items=max_items,
            inbound_per_unit=inbound_per_unit,
            max_pages=max_pages,
        )
        if not records and sanitized_existing == 0:
            logger.warning("No valid IP-clean SKUs harvested for Weiner's Ltd.")
            return 0

        if records:
            df_new = pd.DataFrame(records)
            dfs = [df_new]
            if NORM_PQ.exists():
                try:
                    dfs.append(pd.read_parquet(NORM_PQ))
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
                f"Saved {len(df):,} Weiner's Ltd SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} "
                f"(enqueued {enq:,} into SQLite queue | has_upcs={has_any_upc})."
            )
            total_out = len(df)
        else:
            has_any_upc = False
            total_out = sanitized_existing

        if not skip_pipeline and (run_pipeline or len(records) > 0 or sanitized_existing > 0):
            pipeline_cmds: List[List[str]] = []
            if has_any_upc:
                pipeline_cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                    "--vendors", VENDOR_NAME,
                    "--max-rows", "8500",
                ])
            pipeline_cmds.extend([
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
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
    parser = argparse.ArgumentParser(description="Weiner's Ltd Catalog Scraper v3.7")
    parser.add_argument("--max-items", type=int, default=0)
    parser.add_argument("--max-pages", type=int, default=40)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--run-pipeline", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true")
    args = parser.parse_args()

    run_ingestion(
        max_items=args.max_items,
        max_pages=args.max_pages,
        inbound_per_unit=args.inbound_per_unit,
        run_pipeline=args.run_pipeline,
        skip_pipeline=args.skip_pipeline,
    )
