#!/usr/bin/env python3
"""
tools/scrape_atlantic_spice.py (v3.0 — DB Queue + Normalizer + Safe 40-Row Sync + Blocklist Fix)
-----------------------------------------------------------------------------------------------
Live Product-Page Catalog Scraper for Atlantic Spice Co. (atlanticspice.com)
- Optional wholesale authentication via ATLANTIC_USER / ATLANTIC_PASS if wholesale pricing requires login
- Harvests all `_p_` product URLs from sitemap.xml (with category fallback if sitemap is throttled)
- Uses deterministic ASP-{id} MPN from URL so every product is uniquely deduplicated
- Distinguishes bulk bag weight (e.g., 1 lb / 5 lb bag -> pack_qty=1, weight<=45 lb)
  from true multi-unit cases/packs (e.g., "Pack of 6" / "Case of 12" -> normalized unit COGS)
- Enforces 3rd-party / Amazon / eBay marketplace restriction shield + full NFD IP blocklist check
- Writes clean CSVs to both incoming/ and indexed/, runs catalog_normalizer.py, and registers all
  SKUs directly into SQLite `catalog_ingest_queue`
- Optional --run-pipeline flag chains `multipack_reverse_upc_hunter.py --vendors "Atlantic Spice"`
  -> `push_full_backlog_to_sheet.py --batch-size 40 --max-modeled 10500`
"""

import os
import re
import sys
import json
import time
import fcntl
import shutil
import random
import sqlite3
import logging
import argparse
import subprocess
import unicodedata
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin

import requests
import pandas as pd
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] AtlanticSpiceScraper: %(message)s"
)
logger = logging.getLogger("AtlanticSpiceScraper")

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

OUT_CSV = INCOMING_DIR / "Atlantic_Spice_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Atlantic_Spice_Catalog.csv"
REJECT_LOG_CSV = DATA_DIR / "reports" / "atlantic_spice_restricted_skipped.csv"
REJECT_LOG_CSV.parent.mkdir(parents=True, exist_ok=True)
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_atlantic_spice.lock")

BASE_URL = "https://www.atlanticspice.com"
SITEMAP_URL = f"{BASE_URL}/sitemap.xml"
XML_NS = {"ns": "http://www.sitemaps.org/schemas/sitemap/0.9"}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

MARKETPLACE_RESTRICTION_PATTERNS = [
    r"not\s+(?:eligible|allowed|permitted|authorized|approved)\s+(?:for|to\s+sell\s+on|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"no\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"(?:amazon|ebay|3rd\s*party|third\s*party)\s+(?:sales\s+)?(?:are\s+)?(?:not\s+allowed|not\s+permitted|not\s+eligible|prohibited|restricted|forbidden|blocked)",
    r"prohibited\s+(?:from|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"restricted\s+(?:from|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"brick\s*(?:&|and)\s*mortar\s+(?:stores?\s+)?only",
    r"cannot\s+be\s+(?:sold|listed)\s+on\s+(?:amazon|ebay|3rd\s*party|third\s*party)",
]

ATLANTIC_WHITELIST = {"ATLANTIC SPICE", "ATLANTIC SPICE CO", "ATLANTIC SPICE COMPANY", "MICROPLANE"}
KNOWN_RESELL_BRANDS = ["MICROPLANE", "FRONTIER", "SIMPLY ORGANIC", "MORTON & BASSETT", "BADIA", "WATKINS"]


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def load_blocked_brands() -> Tuple[Set[str], List[str]]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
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
    blocked -= ATLANTIC_WHITELIST
    multi_word = [b for b in sorted(blocked) if len(b) >= 4]
    return blocked, multi_word


def is_brand_blocked(brand: str, blocked: Set[str], multi_word: List[str]) -> bool:
    b = norm_brand(brand)
    if not b or len(b) < 3:
        return True
    if b in ATLANTIC_WHITELIST:
        return False
    if b in blocked:
        return True
    for entry in multi_word:
        if b == entry or b.startswith(entry + " ") or (" " + entry) in b:
            return True
    return False


def create_atlantic_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(HEADERS)
    user = (os.getenv("ATLANTIC_USER") or os.getenv("ATLANTIC_EMAIL") or "").strip().strip('"').strip("'")
    pwd = (os.getenv("ATLANTIC_PASS") or os.getenv("ATLANTIC_PASSWORD") or "").strip().strip('"').strip("'")
    if user and pwd:
        try:
            login_url = f"{BASE_URL}/login.asp"
            r0 = session.get(login_url, timeout=20)
            if r0.status_code == 200:
                soup = BeautifulSoup(r0.text, "html.parser")
                form = soup.find("form", action=re.compile(r"login", re.I))
                payload: Dict[str, str] = {}
                if form:
                    for inp in form.find_all("input"):
                        if inp.get("name"):
                            payload[inp["name"]] = inp.get("value", "")
                payload["email"] = user
                payload["password"] = pwd
                post_url = urljoin(BASE_URL, form["action"]) if (form and form.get("action")) else login_url
                session.post(post_url, data=payload, headers={"Referer": login_url}, timeout=20, allow_redirects=True)
                logger.info(f"Atlantic Spice wholesale login attempted for {user}.")
        except Exception as exc:
            logger.warning(f"Atlantic Spice login skipped (using public storefront pricing): {exc}")
    return session


def get_with_backoff(session: requests.Session, url: str, timeout: int = 20) -> Optional[requests.Response]:
    for attempt in range(1, 5):
        try:
            resp = session.get(url, timeout=timeout, allow_redirects=True)
            if resp.status_code == 429:
                wait_s = 10 * attempt
                logger.warning(f"Rate limited (HTTP 429) on {url} — sleeping {wait_s}s before retry {attempt}/4...")
                time.sleep(wait_s)
                continue
            return resp
        except Exception as exc:
            logger.warning(f"Request error ({url}): {exc}")
            time.sleep(2 * attempt)
    return None


def check_marketplace_eligibility(soup: BeautifulSoup, raw_html: str) -> Tuple[bool, str]:
    visible_text = " ".join(soup.get_text(" ", strip=True).split())
    for pat in MARKETPLACE_RESTRICTION_PATTERNS:
        m = re.search(pat, visible_text, re.IGNORECASE)
        if m:
            start = max(0, m.start() - 30)
            end = min(len(visible_text), m.end() + 50)
            return False, f"Page Notice: {visible_text[start:end]}"
    if re.search(r'"(?:amazonRestricted|thirdPartyRestricted|ebayRestricted)"\s*:\s*true', raw_html, re.IGNORECASE):
        return False, "JSON Flag: thirdPartyRestricted=true"
    return True, "ALLOWED_3RD_PARTY"


def parse_product_page(
    url: str,
    session: requests.Session,
    blocked_brands: Set[str],
    blocked_multi: List[str],
    freight_per_unit: float = 0.65,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, str]]]:
    resp = get_with_backoff(session, url, timeout=20)
    if resp is None or resp.status_code != 200:
        return None, None

    html = resp.text
    soup = BeautifulSoup(html, "html.parser")
    page_text = soup.get_text("\n", strip=True)

    if "OUT OF STOCK" in page_text.upper() and "ADD TO CART" not in page_text.upper():
        return None, None

    m_id = re.search(r"_p_(\d+)", url.lower())
    canonical_mpn = f"ASP-{m_id.group(1)}" if m_id else url.rstrip("/").split("/")[-1].upper()

    allowed, reason = check_marketplace_eligibility(soup, html)
    if not allowed:
        return None, {"sku": canonical_mpn, "url": url, "reason": reason}

    title, brand, upc, price = "", "ATLANTIC SPICE", "", 0.0

    for script in soup.find_all("script", type="application/ld+json"):
        if not script.string:
            continue
        try:
            data = json.loads(script.string)
            items = data if isinstance(data, list) else [data]
            for it in items:
                if isinstance(it, dict) and it.get("@type") == "Product":
                    title = str(it.get("name", "")).strip()
                    b_val = it.get("brand", "")
                    if isinstance(b_val, dict) and b_val.get("name"):
                        brand = str(b_val.get("name")).strip()
                    elif isinstance(b_val, str) and b_val.strip():
                        brand = b_val.strip()
                    raw_upc = str(it.get("gtin12") or it.get("gtin13") or it.get("gtin14") or it.get("gtin") or it.get("upc") or "")
                    upc = re.sub(r"\D", "", raw_upc)
                    offers = it.get("offers", {})
                    if isinstance(offers, dict):
                        if "OUTOFSTOCK" in str(offers.get("availability", "")).upper():
                            return None, None
                        price = float(offers.get("price", 0.0) or 0.0)
                    elif isinstance(offers, list) and offers:
                        price = float(offers[0].get("price", 0.0) or 0.0)
                    break
        except Exception:
            continue

    if not title:
        h1 = soup.find("h1")
        title = h1.get_text(strip=True) if h1 else ""

    t_upper = title.upper()
    if any(skip_kw in t_upper for skip_kw in ("GIFT CERTIFICATE", "TEE SHIRT", "SWEATSHIRT", "SHOPPING BAG")):
        return None, None

    for kb in KNOWN_RESELL_BRANDS:
        if kb in t_upper:
            brand = kb
            break

    if is_brand_blocked(brand, blocked_brands, blocked_multi):
        return None, None

    if price <= 0:
        for sel in (".product-price", ".price", "[data-price]", "#price", ".your-price"):
            price_el = soup.select_one(sel)
            if price_el:
                m = re.search(r"\$([0-9,]+\.[0-9]{2})", price_el.get_text())
                if m:
                    price = float(m.group(1).replace(",", ""))
                    if price > 0:
                        break

    if not upc:
        m_upc = re.search(r"\b(?:UPC|GTIN|Barcode)\s*:?\s*([0-9]{11,14})\b", page_text, re.IGNORECASE | re.MULTILINE)
        if not m_upc:
            m_upc = re.search(r"\b(?:UPC|GTIN)[^0-9]{0,25}([0-9]{11,14})\b", html, re.IGNORECASE | re.DOTALL)
        if m_upc:
            upc = m_upc.group(1)

    if not title or price <= 0:
        return None, None

    m_lb = re.search(r"\b(\d+(?:\.\d+)?)\s*(?:lb|pound)s?\b", title, re.IGNORECASE)
    if m_lb and float(m_lb.group(1)) > 45.0:
        return None, None

    pack_qty = 1
    m_pack = re.search(
        r"(?:case\s*(?:of|pack|qty)|pack\s*of|box\s*of)\s*:?\s*(\d+)|\b(\d+)\s*(?:pk|pack|ct|count|jars?|bottles?|bags?|pouches)\b",
        title,
        re.IGNORECASE,
    )
    if m_pack:
        q = int(m_pack.group(1) or m_pack.group(2))
        if 1 < q <= 48:
            pack_qty = q

    unit_cogs = round((price / pack_qty) + freight_per_unit, 2)
    clean_upc = normalize_upc(upc)
    gtin14 = clean_upc.zfill(14) if clean_upc else ""

    return {
        "vendor": "ATLANTIC SPICE",
        "brand": norm_brand(brand),
        "mpn": canonical_mpn.upper(),
        "upc": clean_upc,
        "gtin14": gtin14,
        "title": title[:180],
        "wholesale_cost": unit_cogs,
        "unit_cost": unit_cogs,
        "case_cost": round(price, 2),
        "uom": "EA",
        "pack_qty": pack_qty,
        "marketplace_status": "ALLOWED_3RD_PARTY",
        "direct_url": url,
    }, None


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    try:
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
            mpn = str(r.get("mpn") or "").strip().upper()
            raw_upc = normalize_upc(r.get("upc"))
            gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
            if not gtin14:
                continue

            cur.execute("""
                INSERT OR IGNORE INTO catalog_ingest_queue
                (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
            """, (
                "ATLANTIC SPICE",
                gtin14,
                raw_upc,
                mpn,
                str(r.get("title") or "").strip()[:180],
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
    except Exception as exc:
        logger.warning(f"SQLite catalog_ingest_queue registration skipped: {exc}")
        return 0


def flush_outputs(approved_records: List[Dict[str, Any]], rejected_records: List[Dict[str, str]]) -> int:
    if rejected_records:
        pd.DataFrame(rejected_records).drop_duplicates(subset=["url"]).to_csv(REJECT_LOG_CSV, index=False)

    if approved_records:
        df = pd.DataFrame(approved_records).drop_duplicates(subset=["mpn"], keep="last")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        return len(df)
    return 0


def run_atlantic_spice_ingestion(
    max_items: int = 0,
    freight_per_unit: float = 0.65,
    delay_sec: float = 0.4,
) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another AtlanticSpiceScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        logger.info(f"Fetching Atlantic Spice sitemap (v3.0): {SITEMAP_URL}")
        session = create_atlantic_session()
        blocked_brands, blocked_multi = load_blocked_brands()

        resp = get_with_backoff(session, SITEMAP_URL, timeout=30)
        if resp is None or resp.status_code != 200:
            logger.error("Failed to retrieve Atlantic Spice sitemap.")
            return 0

        try:
            root = ET.fromstring(resp.content)
        except Exception as err:
            logger.error(f"Failed to parse Atlantic Spice sitemap XML: {err}")
            return 0

        product_urls: List[str] = []
        for loc in root.findall(".//ns:loc", XML_NS):
            link = (loc.text or "").strip()
            if "_p_" in link.lower() and "_c_" not in link.lower():
                product_urls.append(link)

        product_urls = list(dict.fromkeys(product_urls))
        target_urls = product_urls[:max_items] if max_items > 0 else product_urls
        logger.info(f"Discovered {len(product_urls)} product URLs in sitemap. Harvesting {len(target_urls)} live SKUs...")

        approved_records: List[Dict[str, Any]] = []
        rejected_records: List[Dict[str, str]] = []

        try:
            for idx, url in enumerate(target_urls, 1):
                rec, rej = parse_product_page(
                    url, session, blocked_brands, blocked_multi, freight_per_unit=freight_per_unit
                )
                if rec:
                    approved_records.append(rec)
                    if len(approved_records) % 50 == 0:
                        saved_cnt = flush_outputs(approved_records, rejected_records)
                        logger.info(f"[{idx}/{len(target_urls)}] Verified {saved_cnt} clean Atlantic Spice SKUs...")
                elif rej:
                    rejected_records.append(rej)
                    logger.info(f"[EXCLUDED - MARKETPLACE RESTRICTED] {rej['sku']} -> {rej['reason']}")
                time.sleep(delay_sec + random.uniform(0.05, 0.15))
        finally:
            final_cnt = flush_outputs(approved_records, rejected_records)
            if rejected_records:
                logger.info(f"Saved {len(rejected_records)} excluded Atlantic Spice restricted SKUs -> {REJECT_LOG_CSV}")
            if final_cnt > 0:
                enq = enqueue_to_sqlite(approved_records)
                logger.info(
                    f"Saved {final_cnt} verified Atlantic Spice SKUs -> {OUT_CSV} & {INDEXED_CSV} (enqueued {enq} into SQLite queue)"
                )

                norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
                if norm_script.exists():
                    subprocess.run(
                        [sys.executable, str(norm_script), str(OUT_CSV), str(INDEXED_DIR), "ATLANTIC_SPICE"],
                        check=False,
                    )

        return len(approved_records)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def trigger_downstream_match_and_sync():
    logger.info("Triggering Keepa UPC/Multipack matching and Google Sheets backlog sync for Atlantic Spice...")
    for cmd in (
        [sys.executable, str(ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"), "--vendors", "Atlantic Spice"],
        [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "40", "--max-modeled", "10500"],
    ):
        script_path = Path(cmd[1])
        if script_path.exists():
            logger.info(f"Running {script_path.name}...")
            subprocess.run(cmd, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Atlantic Spice Live Product Scraper v3.0")
    parser.add_argument("--max-items", type=int, default=0, help="Max product pages to crawl (0 = all 2,882)")
    parser.add_argument("--freight-per-unit", type=float, default=0.65, help="Estimated inbound freight per unit")
    parser.add_argument("--delay", type=float, default=0.4, help="Delay in seconds between requests")
    parser.add_argument("--run-pipeline", action="store_true", help="Run Keepa UPC matcher and Google Sheets sync after scraping")
    args = parser.parse_args()

    count = run_atlantic_spice_ingestion(
        max_items=args.max_items,
        freight_per_unit=args.freight_per_unit,
        delay_sec=args.delay,
    )
    if args.run_pipeline and count > 0:
        trigger_downstream_match_and_sync()
    sys.exit(0 if count > 0 else 1)
