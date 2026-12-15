#!/usr/bin/env python3
"""
tools/scrape_marlo_beauty.py (v3.2 — Shared DISTRIBUTOR_USER/PASS + HTTP/1.1 Chromium + Direct Parquet)
-----------------------------------------------------------------------------------------------------
Authenticates to Marlo Beauty Supply (`marlobeauty.com`) using `MARLO_USER` / `DISTRIBUTOR_USER`
(`wholesale.bizbridge@gmail.com`) and `MARLO_PASS` / `DISTRIBUTOR_PASS` (or `MARLO_COOKIE`),
harvests open-brand salon, haircare, nail, skincare, and spa supply SKUs via HTTP/1.1 Chromium +
JSON/DOM extraction, filters out `ip_blocklist.json` brands, and exports `Marlo_Beauty_Catalog.csv`
+ `indexed/marlo_beauty_normalized.csv/.parquet` + SQLite `catalog_ingest_queue`.
"""

import argparse
import fcntl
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
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus, urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MarloBeautyScraper: %(message)s",
)
logger = logging.getLogger("MarloBeautyScraper")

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

OUT_CSV = INCOMING_DIR / "Marlo_Beauty_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Marlo_Beauty_Catalog.csv"
NORM_CSV = INDEXED_DIR / "marlo_beauty_normalized.csv"
NORM_PQ = INDEXED_DIR / "marlo_beauty_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_marlo_beauty.lock")

BASE_URL = "https://www.marlobeauty.com"
MARLO_USER = (
    os.getenv("MARLO_USER")
    or os.getenv("MARLO_EMAIL")
    or os.getenv("DISTRIBUTOR_USER")
    or "wholesale.bizbridge@gmail.com"
).strip().strip('"').strip("'")
MARLO_PASS = (
    os.getenv("MARLO_PASS")
    or os.getenv("MARLO_PASSWORD")
    or os.getenv("DISTRIBUTOR_PASS")
    or ""
).strip().strip('"').strip("'")
MARLO_COOKIE = (os.getenv("MARLO_COOKIE") or "").strip().strip('"').strip("'")

CATEGORY_URLS = [
    f"{BASE_URL}/hair/shampoo-conditioner",
    f"{BASE_URL}/hair/styling-products",
    f"{BASE_URL}/hair/hair-color-developers",
    f"{BASE_URL}/hair/appliances-tools",
    f"{BASE_URL}/nails/gel-polish-lacquer",
    f"{BASE_URL}/nails/nail-care-implements",
    f"{BASE_URL}/skin-spa/waxing-hair-removal",
    f"{BASE_URL}/skin-spa/facial-skincare",
    f"{BASE_URL}/barber/clippers-trimmers-blades",
    f"{BASE_URL}/salon-essentials/capes-towels-sanitation",
]

SEARCH_TERMS = [
    "babylisspro",
    "andis clipper",
    "wahl trimmer",
    "olaplex",
    "redken",
    "matrix biolage",
    "chi silk",
    "biosilk",
    "gi gi wax",
    "satin smooth",
    "cnd shellac",
    "opi gel",
    "barbicide",
    "cricket comb",
    "ibd builder gel",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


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
    b = norm_brand(brand)
    t = norm_brand(title)
    if b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b or (" " + blk + " ") in f" {t} "):
            return True
    return False


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def parse_price(val: Any) -> float:
    if isinstance(val, (int, float)):
        return float(val) if float(val) > 0 else 0.0
    if isinstance(val, dict):
        for k in ("without_tax", "with_tax", "value", "price", "amount", "sale_price"):
            if val.get(k) is not None:
                v = parse_price(val[k])
                if v > 0:
                    return v
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(val or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 144:
            return val
    return 1


def is_session_authenticated(sess: requests.Session) -> bool:
    try:
        r = sess.get(f"{BASE_URL}/account.php?action=order_status", timeout=20, allow_redirects=True)
        html_low = r.text.lower()
        if "login.php" not in r.url.lower() and ("sign out" in html_low or "log out" in html_low or "order status" in html_low):
            return True
    except Exception:
        pass
    return False


def create_authenticated_marlo_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": f"{BASE_URL}/",
    })

    if MARLO_COOKIE:
        for part in MARLO_COOKIE.split(";"):
            if "=" in part:
                k, v = part.strip().split("=", 1)
                sess.cookies.set(k.strip(), v.strip(), domain=".marlobeauty.com")
        if is_session_authenticated(sess):
            logger.info("Authenticated Marlo Beauty session via MARLO_COOKIE.")
            return sess
        logger.warning("MARLO_COOKIE expired or invalid — falling back to MARLO_USER / DISTRIBUTOR_USER login...")

    if not MARLO_USER or not MARLO_PASS:
        raise RuntimeError(
            "FAIL-CLOSED: Missing MARLO_USER/DISTRIBUTOR_USER or MARLO_PASS/DISTRIBUTOR_PASS in Railway Variables."
        )

    try:
        from playwright.sync_api import sync_playwright
    except ImportError as exc:
        raise RuntimeError("Playwright not installed; cannot authenticate to Marlo Beauty.") from exc

    logger.info(f"Attempting headless Playwright B2B login (HTTP/1.1 mode) as {MARLO_USER} at {BASE_URL}/login.php...")
    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-http2",
                "--disable-blink-features=AutomationControlled",
            ],
        )
        ctx = browser.new_context(
            user_agent=USER_AGENT,
            viewport={"width": 1366, "height": 900},
            ignore_https_errors=True,
        )
        page = ctx.new_page()
        page.goto(f"{BASE_URL}/login.php", wait_until="domcontentloaded", timeout=35000)
        page.wait_for_timeout(2000)

        email_loc = page.locator(
            "#login_email:visible, input[name='login_email']:visible, input[type='email']:visible, input[name*='email' i]:visible"
        ).first
        pass_loc = page.locator(
            "#login_pass:visible, input[name='login_pass']:visible, input[type='password']:visible"
        ).first

        if email_loc.count() > 0 and pass_loc.count() > 0:
            email_loc.fill(MARLO_USER, timeout=12000)
            pass_loc.fill(MARLO_PASS, timeout=12000)
            submit_btn = page.locator(
                "input[type='submit']:visible, button[type='submit']:visible, button:has-text('Sign in'):visible, button:has-text('Log in'):visible"
            ).first
            if submit_btn.count() > 0:
                submit_btn.click(timeout=12000)
            else:
                page.keyboard.press("Enter")
            page.wait_for_timeout(5000)

        for c in ctx.cookies():
            sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".marlobeauty.com"))

        html_low = page.content().lower()
        curr_url = page.url.lower()
        browser.close()

        if ("login.php" not in curr_url and ("sign out" in html_low or "log out" in html_low or "account.php" in html_low)) or is_session_authenticated(sess):
            logger.info(f"Authenticated Marlo Beauty B2B session for {MARLO_USER}.")
            return sess

    raise RuntimeError(
        f"FAIL-CLOSED: Marlo Beauty login did not establish an authenticated session for {MARLO_USER}. "
        "Verify DISTRIBUTOR_USER/DISTRIBUTOR_PASS or MARLO_USER/MARLO_PASS in Railway Variables."
    )


def extract_cards_from_html(html: str, blocked: Set[str], inbound_per_unit: float) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
    rows: List[Dict[str, Any]] = []

    for card in soup.select(".product, .productGrid .product, article.card, [data-product-id], li.product"):
        link_el = card.select_one("h4.card-title a, .card-title a, a[href]")
        if not link_el:
            continue
        href = urljoin(BASE_URL, link_el.get("href", "").split("?")[0].split("#")[0])
        title = re.sub(r"\s+", " ", link_el.get_text(" ", strip=True))
        if len(title) < 4:
            continue

        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        brand_el = card.select_one(".card-text[data-test-info-type='brandName'], .brand, [data-brand]")
        brand = brand_el.get_text(" ", strip=True) if brand_el else title.split()[0]
        if is_blocked(brand, title, blocked):
            continue

        price = 0.0
        for sel in ("[data-product-price-without-tax]", ".price--withoutTax", ".price--main", ".price"):
            p_el = card.select_one(sel)
            if p_el:
                price = parse_price(p_el.get_text(" ", strip=True))
                if price > 0:
                    break
        if price <= 0:
            price = parse_price(card_text)
        if price <= 0.50:
            continue

        sku_raw = str(card.get("data-sku") or card.get("data-product-id") or "").strip().upper()
        if not sku_raw:
            sku_m = re.search(r"(?:SKU|Item\s*#|Part\s*#)\s*:?\s*([A-Z0-9\-]{3,24})", card_text, re.I)
            if sku_m:
                sku_raw = sku_m.group(1).upper()
            else:
                slug = href.rstrip("/").split("/")[-1]
                sku_raw = re.sub(r"[^A-Z0-9\-]", "", slug.upper())[:24]

        upc_m = re.search(r"\b(\d{12,14})\b", card_text)
        upc = normalize_upc(upc_m.group(1)) if upc_m else ""
        pack_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round((price / pack_qty) + inbound_per_unit, 4)

        rows.append({
            "vendor": "MARLO BEAUTY",
            "brand": norm_brand(brand),
            "sku": sku_raw,
            "mpn": sku_raw,
            "clean_mpn": re.sub(r"[^A-Z0-9]", "", sku_raw),
            "upc": upc,
            "gtin14": upc.zfill(14) if upc else "",
            "title": title[:180],
            "wholesale_cost": unit_cost,
            "unit_cost": unit_cost,
            "pack_price": round(price, 4),
            "pack_qty": pack_qty,
            "case_qty": pack_qty,
            "direct_url": href,
        })
    return rows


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
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue
        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "MARLO BEAUTY",
            gtin14,
            raw_upc,
            mpn,
            str(r.get("title") or "").strip()[:180],
            round(float(r["unit_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount
    conn.commit()
    conn.close()
    return inserted


def run_marlo_beauty_ingestion(
    max_items: int = 3000,
    max_pages: int = 5,
    inbound_per_unit: float = 0.35,
    dry_run: bool = False,
) -> int:
    logger.info("Starting authenticated full-catalog Marlo Beauty Supply scrape (v3.2)...")
    blocked = load_blocked_brands()
    session = create_authenticated_marlo_session()

    collected: Dict[str, Dict[str, Any]] = {}
    targets: List[str] = list(CATEGORY_URLS)
    for term in SEARCH_TERMS:
        targets.append(f"{BASE_URL}/search.php?search_query={quote_plus(term)}")

    for base_target in targets:
        if len(collected) >= max_items:
            break
        for pg in range(1, max_pages + 1):
            if len(collected) >= max_items:
                break
            sep = "&" if "?" in base_target else "?"
            url = f"{base_target}{sep}page={pg}" if pg > 1 else base_target
            try:
                resp = session.get(url, timeout=25)
                if resp.status_code != 200:
                    break
                batch = extract_cards_from_html(resp.text, blocked, inbound_per_unit)
                added = 0
                for item in batch:
                    if len(collected) >= max_items:
                        break
                    key = f"{item['sku']}::{item['title'][:55]}"
                    if key not in collected:
                        collected[key] = item
                        added += 1
                if added > 0:
                    logger.info(f"Marlo Beauty {base_target} (p.{pg}) -> +{added} SKUs (total={len(collected):,})")
                if added == 0:
                    break
                time.sleep(0.35)
            except Exception as exc:
                logger.warning(f"Marlo Beauty fetch notice on {url}: {exc}")
                break

    rows = list(collected.values())
    if not rows:
        logger.warning("No Marlo Beauty rows scraped; keeping existing 622-SKU catalog intact.")
        return 0

    if not dry_run:
        df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"], keep="last")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        enq = enqueue_to_sqlite(rows)
        logger.info(f"Saved {len(df):,} Marlo Beauty SKUs -> {INDEXED_CSV} & {NORM_PQ} (enqueued {enq:,} into queue).")

        norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
        if norm_script.exists():
            subprocess.run(
                [sys.executable, str(norm_script), str(OUT_CSV), str(INDEXED_DIR), "MARLO_BEAUTY"],
                check=False,
            )

    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Authenticated Marlo Beauty Supply Catalog Scraper (v3.2)")
    parser.add_argument("--max-items", type=int, default=3000)
    parser.add_argument("--max-pages", type=int, default=5)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another MarloBeautyScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        run_marlo_beauty_ingestion(
            max_items=args.max_items,
            max_pages=args.max_pages,
            inbound_per_unit=args.inbound_per_unit,
            dry_run=args.dry_run,
        )
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
