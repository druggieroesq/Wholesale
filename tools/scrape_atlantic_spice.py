#!/usr/bin/env python3
"""
tools/scrape_atlantic_spice.py (v3.8 — --match-only + Real MPN/JSON-LD + Expanded Resell Brands)
-------------------------------------------------------------------------------------------------
Upgrades in v3.8:
- Adds `--match-only` flag to run `match_catalog_against_candidate_cache()` immediately against
  the existing 2,356-row `atlantic_spice_normalized.parquet` without re-crawling or spending Keepa tokens.
- Fixes `KeyError: 'wholesale_cost'` by falling back through `wholesale_cost -> unit_cost -> cost -> price`.
- Extracts real `mpn` / `model` / `sku` from JSON-LD and page text instead of blindly forcing `ASP-<id>`.
- Expands `KNOWN_RESELL_BRANDS` (e.g., ANN CLARK, WILTON, BALL, HARNEY & SONS, YOGI TEA, etc.).
- Preserves v3.7 safe upsert, word-boundary blocklist, `--run-pipeline` gating, and proxy handling.
"""

import argparse
import fcntl
import html
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import unicodedata
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "ATLANTIC SPICE"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] AtlanticSpiceScraper: %(message)s",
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
NORM_CSV = INDEXED_DIR / "atlantic_spice_normalized.csv"
NORM_PQ = INDEXED_DIR / "atlantic_spice_normalized.parquet"
REJECT_LOG_CSV = DATA_DIR / "reports" / "atlantic_spice_restricted_skipped.csv"
REJECT_LOG_CSV.parent.mkdir(parents=True, exist_ok=True)
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SEEN_ASINS_FILE = DATA_DIR / "atlantic_spice_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_atlantic_spice.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BASE_URL = "https://www.atlanticspice.com"
SITEMAP_URL = f"{BASE_URL}/sitemap.xml"
XML_NS = {"ns": "http://www.sitemaps.org/schemas/sitemap/0.9"}
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv(
            "WEBHOOK_URL",
            "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
        ),
    ),
).strip()

PRESERVED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
    "MANUAL_REVIEW",
    "DISMISSED",
)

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
KNOWN_RESELL_BRANDS = [
    "MICROPLANE", "FRONTIER", "SIMPLY ORGANIC", "MORTON & BASSETT", "BADIA", "WATKINS",
    "ANN CLARK", "WILTON", "BALL", "KERR", "NORPRO", "SPICE ISLANDS", "MCCORMICK",
    "HARNEY & SONS", "YOGI TEA", "NUMI", "TRADITIONAL MEDICINALS", "CELESTIAL SEASONINGS",
    "DAVIDSONS TEA", "LAWRYS", "TONES", "STARWEST BOTANICALS",
]

ATLANTIC_DISCOVERY_BRANDS = [
    "Frontier Co-op",
    "Simply Organic",
    "Starwest Botanicals",
    "Badia",
    "Watkins",
    "Microplane",
    "Spice Islands",
    "Tone's",
    "Lawry's",
    "Morton & Bassett",
    "Anthony's",
    "Terrasoul Superfoods",
    "Davidson's Tea",
    "Harney & Sons",
    "Numi",
    "Traditional Medicinals",
    "Yogi Tea",
    "Celestial Seasonings",
    "McCormick Culinary",
    "Penzy's",
]


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific ATLANTIC_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("ATLANTIC_USER", "ATLANTIC_EMAIL")
    pwd = first("ATLANTIC_PASS", "ATLANTIC_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


def get_requests_proxies() -> Optional[Dict[str, str]]:
    """Returns a requests-compatible proxies dict from RESIDENTIAL_PROXY / PLAYWRIGHT_PROXY."""
    raw = (
        os.getenv("RESIDENTIAL_PROXY")
        or os.getenv("PLAYWRIGHT_PROXY")
        or ""
    ).strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"
    return {"http": raw, "https": raw}


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\*+Note:.*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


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
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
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
    """v3.7: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or len(b) < 3:
        return True
    if b in ATLANTIC_WHITELIST:
        return False
    if b in blocked:
        return True
    return any(
        b == entry or re.search(rf"\b{re.escape(entry)}\b", b)
        for entry in multi_word
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """v3.7: Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols or not row.get("asin"):
        return 0
    row["updated_at"] = datetime.now(timezone.utc).isoformat()
    use_cols = [c for c in row if c in cols]
    if "asin" not in use_cols:
        return 0
    sets = ",".join(f"{c}=excluded.{c}" for c in use_cols if c != "asin")
    preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_STATUSES)
    cur = conn.execute(
        f"INSERT INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)}) "
        f"ON CONFLICT(asin) DO UPDATE SET {sets} "
        f"WHERE verified_deals.status NOT IN ({preserved_sql}) "
        f"AND UPPER(COALESCE(verified_deals.notes, '')) NOT LIKE '%FINALIZED%'",
        [row[c] for c in use_cols],
    )
    return cur.rowcount


def create_atlantic_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(HEADERS)
    req_proxies = get_requests_proxies()
    if req_proxies:
        session.proxies.update(req_proxies)
    dist_user, dist_pass = get_distributor_credentials()
    if dist_user and dist_pass:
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
                payload["email"] = dist_user
                payload["password"] = dist_pass
                post_url = urljoin(BASE_URL, form["action"]) if (form and form.get("action")) else login_url
                session.post(post_url, data=payload, headers={"Referer": login_url}, timeout=20, allow_redirects=True)
                logger.info(f"Atlantic Spice wholesale login attempted for {dist_user}.")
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

    html_doc = resp.text
    soup = BeautifulSoup(html_doc, "html.parser")
    page_text = soup.get_text("\n", strip=True)

    if "OUT OF STOCK" in page_text.upper() and "ADD TO CART" not in page_text.upper():
        return None, None

    m_id = re.search(r"_p_(\d+)", url.lower())
    fallback_sku = f"ASP-{m_id.group(1)}" if m_id else url.rstrip("/").split("/")[-1].upper()

    allowed, reason = check_marketplace_eligibility(soup, html_doc)
    if not allowed:
        return None, {"sku": fallback_sku, "url": url, "reason": reason}

    title, brand, upc, real_mpn, price = "", VENDOR_NAME, "", "", 0.0

    for script in soup.find_all("script", type="application/ld+json"):
        if not script.string:
            continue
        try:
            data = json.loads(script.string)
            items = data if isinstance(data, list) else [data]
            for it in items:
                if isinstance(it, dict) and it.get("@type") == "Product":
                    title = clean_title(it.get("name", ""))
                    b_val = it.get("brand", "")
                    if isinstance(b_val, dict) and b_val.get("name"):
                        brand = str(b_val.get("name")).strip()
                    elif isinstance(b_val, str) and b_val.strip():
                        brand = b_val.strip()
                    raw_mpn = str(it.get("mpn") or it.get("model") or it.get("sku") or "").strip().upper()
                    if raw_mpn and not raw_mpn.startswith("ASP") and len(raw_mpn) >= 4:
                        real_mpn = raw_mpn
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
        title = clean_title(h1.get_text(strip=True)) if h1 else ""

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
            m_upc = re.search(r"\b(?:UPC|GTIN)[^0-9]{0,25}([0-9]{11,14})\b", html_doc, re.IGNORECASE | re.DOTALL)
        if m_upc:
            upc = m_upc.group(1)

    if not real_mpn:
        m_mpn = re.search(r"\b(?:MPN|Mfr\s*Part\s*#|Model\s*#)\s*:?\s*([A-Z0-9\-]{4,24})\b", page_text, re.IGNORECASE)
        if m_mpn:
            cand = m_mpn.group(1).strip().upper()
            if not cand.startswith("ASP"):
                real_mpn = cand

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
    canonical_mpn = real_mpn or fallback_sku
    mpn_up = canonical_mpn.upper()
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_up)

    return {
        "vendor": VENDOR_NAME,
        "brand": norm_brand(brand),
        "sku": fallback_sku.upper(),
        "mpn": mpn_up,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": clean_upc,
        "upc_gtin14": gtin14,
        "gtin14": gtin14,
        "order_method": "HAS_UPC" if clean_upc else "ORDER_BY_MPN",
        "title": title[:180],
        "wholesale_cost": unit_cogs,
        "unit_cost": unit_cogs,
        "case_cost": round(price, 2),
        "uom": "EA",
        "pack_qty": pack_qty,
        "case_qty": pack_qty,
        "in_stock": "YES",
        "marketplace_status": "ALLOWED_3RD_PARTY",
        "direct_url": url,
    }, None


def title_signature(title: str) -> str:
    t = re.sub(r"[^A-Z0-9\s]", " ", clean_title(title).upper())
    stop = {"THE", "AND", "FOR", "WITH", "ORGANIC", "BULK", "BAG", "POUCH", "SPICE", "CO", "ATLANTIC", "PACK", "UNIT", "COUNT"}
    tokens = [w for w in t.split() if len(w) >= 3 and w not in stop]
    return " ".join(sorted(tokens[:5]))


def match_catalog_against_candidate_cache(
    records: List[Dict[str, Any]],
    blocked: Set[str],
    blocked_multi: List[str],
) -> List[Dict[str, Any]]:
    """Matches Atlantic Spice catalog rows against SQLite `candidate_cache` via UPC, MPN, or title/weight signature."""
    if not records or not os.path.exists(DB_PATH):
        return []

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    try:
        cc_rows = cur.execute("""
            SELECT asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold,
                   avg90_bb, current_bb, referral_pct, fba_fee, num_sellers, amazon_pack_qty
            FROM candidate_cache
            WHERE current_bb >= 13.5 AND monthly_sold >= ?
        """, (int(MIN_VERIFIED_VELOCITY),)).fetchall()
    except Exception:
        conn.close()
        return []

    by_upc: Dict[str, tuple] = {}
    by_mpn: Dict[str, tuple] = {}
    by_sig: Dict[str, tuple] = {}
    for row in cc_rows:
        u = normalize_upc(row[3])
        if u:
            by_upc[u] = row
        m = re.sub(r"[^A-Z0-9]", "", str(row[4] or "").upper())
        if len(m) >= 4:
            by_mpn[m] = row
        sig = title_signature(row[1])
        if len(sig) >= 10:
            by_sig[sig] = row

    matched_leads: List[Dict[str, Any]] = []
    seen_asins: Set[str] = set()
    now_iso = datetime.now(timezone.utc).isoformat()

    for rec in records:
        u = normalize_upc(rec.get("upc"))
        m = re.sub(r"[^A-Z0-9]", "", str(rec.get("mpn") or "").upper())
        sig = title_signature(rec.get("title", ""))
        cand = by_upc.get(u) or (by_mpn.get(m) if not m.startswith("ASP") else None) or by_sig.get(sig)
        if not cand:
            continue

        asin, amz_title, brand, amz_upc, amz_mpn, bsr, drops90, vel, a90_bb, curr_bb, ref_pct, fba_fee, sellers, amz_pack = cand
        if asin in seen_asins or is_brand_blocked(brand, blocked, blocked_multi):
            continue

        bb = min(float(curr_bb or 0), float(a90_bb or 0)) if float(a90_bb or 0) > 0 else float(curr_bb or 0)
        if bb < 13.5:
            continue

        pack_mult = max(1, int(amz_pack or 1))
        base_cost = float(rec.get("wholesale_cost") or rec.get("unit_cost") or rec.get("cost") or rec.get("price") or 0)
        landed_cogs = round(base_cost * pack_mult, 2)
        if landed_cogs <= 0.05:
            continue

        cogs_ratio = landed_cogs / bb if bb > 0 else 0.0
        r_pct = float(ref_pct or 0.15)
        f_fee = float(fba_fee or 4.50)
        net_profit = round(bb - (bb * r_pct) - f_fee - landed_cogs, 2)
        roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
        vel_i = int(vel or 0)
        our_share = round(vel_i / float(max(2, int(sellers or 2))), 1)
        your_pool = round(our_share * net_profit, 2)

        if vel_i < int(MIN_VERIFIED_VELOCITY) or net_profit < float(MIN_VERIFIED_NET_PROFIT) or your_pool < float(MIN_VERIFIED_PROFIT_POOL) or roi_pct < 25.0:
            continue

        seen_asins.add(asin)
        final_upc = u or normalize_upc(amz_upc)
        order_tag = "[HAS UPC]" if final_upc else "[ORDER BY MPN]"
        is_exact = bool(u and u in by_upc)

        if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
            status = "QUARANTINED_PACK_CHECK"
            tier = "[QUARANTINED — SUB-15% COGS]"
        else:
            status = "ACTIVE" if (is_exact and roi_pct <= 150.0) else "MANUAL_REVIEW"
            tier = "[VERIFIED WHOLESALE]" if is_exact else "[CATALOG TITLE MATCH]"

        lead = {
            "asin": asin,
            "title": amz_title,
            "brand": norm_brand(brand),
            "vendor": VENDOR_NAME,
            "confidence_tier": tier,
            "mpn": rec["mpn"],
            "upc": final_upc,
            "wholesale_cost": landed_cogs,
            "buy_box_price": bb,
            "net_profit": net_profit,
            "roi_pct": roi_pct,
            "monthly_velocity": vel_i,
            "monthly_profit_pool": round(vel_i * net_profit, 2),
            "sales_rank": int(bsr or 0),
            "direct_url": rec.get("direct_url", ""),
            "status": status,
            "notes": f"{order_tag} Atlantic Spice COGS ${landed_cogs:.2f} ({roi_pct:.1f}% ROI) | Your Pool ${your_pool:.2f}/mo | {rec.get('direct_url', '')}",
        }
        matched_leads.append(lead)

        upsert_verified_deal_safe(conn, {
            **lead,
            "roi_percent": roi_pct,
            "created_at": now_iso,
            "updated_at": now_iso,
        })

    conn.commit()
    conn.close()
    logger.info("Matched %d Atlantic Spice catalog SKUs directly against candidate_cache.", len(matched_leads))
    return matched_leads


def keepa_request_with_retry(
    method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    for attempt in range(1, 16):
        try:
            if method == "POST":
                resp = requests.post(url, params=params, json=json_body, headers={"Content-Type": "application/json"}, timeout=45)
            else:
                resp = requests.get(url, params=params, timeout=35)
        except Exception:
            time.sleep(6)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                rm = int(resp.json().get("refillIn") or 0)
                if rm > 0:
                    wait_sec = max(20, int(rm / 1000) + 6)
            except Exception:
                pass
            logger.info("[KEEPA-429] Token bucket empty (%d/15). Waiting %ds...", attempt, wait_sec)
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()
        if isinstance(data.get("tokensLeft"), (int, float)) and data["tokensLeft"] <= 5:
            logger.info("[KEEPA-PACE] tokensLeft=%s; sleeping 15s...", data["tokensLeft"])
            time.sleep(15)
        return data
    raise RuntimeError("Keepa rate limit persisted.")


def post_leads_safe(leads: List[Dict[str, Any]]) -> None:
    if not WEBHOOK_URL or not leads:
        return
    s_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(s_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk, is_last = leads[i : i + 40], (i + 40) >= len(leads)
            for attempt in range(1, 5):
                try:
                    resp = requests.post(
                        WEBHOOK_URL,
                        json={
                            "action": "APPEND_LEADS",
                            "preserve_formulas": True,
                            "preserve_tab_order": True,
                            "sort_ungated_roi": is_last,
                            "leads": chunk,
                            "skip_sync": not is_last,
                        },
                        timeout=180,
                    )
                    if resp.status_code == 200 and resp.text.strip().startswith("{"):
                        break
                except Exception:
                    pass
                time.sleep(5 * attempt)
            time.sleep(1.5)
    finally:
        try:
            fcntl.flock(s_lock, fcntl.LOCK_UN)
            s_lock.close()
        except Exception:
            pass


def run_atlantic_keepa_finder(blocked: Set[str], blocked_multi: List[str], pages: int = 3) -> List[Dict[str, Any]]:
    if not KEEPA_API_KEY:
        return []
    clean_brands = [b for b in ATLANTIC_DISCOVERY_BRANDS if not is_brand_blocked(b, blocked, blocked_multi)]
    seen: Set[str] = set()
    if SEEN_ASINS_FILE.exists():
        try:
            seen = {str(x).upper() for x in json.loads(SEEN_ASINS_FILE.read_text(encoding="utf-8"))}
        except Exception:
            pass

    candidate_asins: List[str] = []
    for page in range(pages):
        selection = {
            "productType": [0],
            "brand": clean_brands[:50],
            "current_BUY_BOX_SHIPPING_gte": 1350,
            "offerCountFBA_lte": 7,
            "current_COUNT_NEW_gte": 2,
            "buyBoxIsAmazon": False,
            "salesRankDrops30_gte": 12,
            "sort": [["salesRankDrops30", "desc"]],
            "perPage": 100,
            "page": page,
        }
        try:
            data = keepa_request_with_retry(
                "POST",
                "https://api.keepa.com/query",
                params={"key": KEEPA_API_KEY, "domain": 1},
                json_body=selection,
            )
            batch = [str(a).strip().upper() for a in (data.get("asinList") or []) if a]
            logger.info("[ATLANTIC-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("Atlantic Spice Keepa Finder error: %s", e)
            break

    new_asins = [a for a in dict.fromkeys(candidate_asins) if a not in seen]
    if not new_asins:
        return []

    qualified: List[Dict[str, Any]] = []
    for i in range(0, len(new_asins), 25):
        chunk = new_asins[i : i + 25]
        try:
            payload = keepa_request_with_retry(
                "GET",
                "https://api.keepa.com/product",
                params={"key": KEEPA_API_KEY, "domain": 1, "asin": ",".join(chunk), "stats": 90, "history": 0},
            )
        except Exception:
            continue

        for prod in (payload.get("products") or []):
            asin = str(prod.get("asin") or "").strip().upper()
            brand = str(prod.get("brand") or "").strip()
            title = clean_title(prod.get("title") or "")
            if len(asin) != 10 or not title or is_brand_blocked(brand, blocked, blocked_multi):
                continue
            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = next((normalize_upc(c) for fld in ("upcList", "eanList") for c in (prod.get(fld) or []) if normalize_upc(c)), "")
            if round((prod.get("packageWeight") or prod.get("itemWeight") or 0) / 453.592, 2) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current, avg90 = stats.get("current") or [], stats.get("avg90") or []
            bb_c = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            a90_c = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_c)
            bb = min(round(bb_c / 100.0, 2), round(a90_c / 100.0, 2)) if a90_c > 0 else round(bb_c / 100.0, 2)
            if bb < 13.50:
                continue

            fba, fbm = max(0, int(stats.get("offerCountFBA") or 0)), max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(fba + fbm, int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0))
            if total_sellers < 2 or not ((fba == 0 and fbm >= 2) or (1 <= fba <= 7)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                continue

            landed_cogs = round(bb * 0.45, 2)
            cogs_ratio = landed_cogs / bb if bb > 0 else 0.0
            ref_fee = round(bb * 0.15, 2)
            fba_c = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_c / 100.0, 2) if fba_c > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            fba_fee = round(base_fba * 1.035 + (0.38 if bb < 15.0 else 0.0), 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 25.0:
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_VERIFIED_PROFIT_POOL):
                continue

            lookup = mpn or upc or title[:45]
            as_url = f"{BASE_URL}/search.asp?keyword={urllib.parse.quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"
            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "MANUAL_REVIEW"
                conf_tier = "[KEEPA BULK DISCOVERY]"

            qualified.append({
                "asin": asin,
                "title": title,
                "brand": norm_brand(brand),
                "monthly_velocity": vel,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "wholesale_cost": landed_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": VENDOR_NAME,
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": as_url,
                "notes": f"{order_tag} Est. Wholesale COGS ${landed_cogs:.2f} (Verify Atlantic Spice Bulk Quote) | UPC: {upc or 'N/A'} | {as_url}",
            })
        time.sleep(1.5)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if qualified and os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            upsert_verified_deal_safe(conn, {
                **item,
                "roi_percent": item["roi_pct"],
                "created_at": now_iso,
                "updated_at": now_iso,
            })
        conn.commit()
        conn.close()

    return qualified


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
        backfilled_upcs = 0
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
                VENDOR_NAME,
                gtin14,
                raw_upc,
                mpn,
                clean_title(r.get("title"))[:180],
                round(float(r.get("wholesale_cost") or r.get("unit_cost") or 0), 4),
                max(1, int(r.get("pack_qty") or 1)),
                str(r.get("direct_url") or "").strip(),
                now_iso,
                now_iso,
            ))
            inserted += cur.rowcount

            if cur.rowcount == 0 and raw_upc:
                upd = cur.execute("""
                    UPDATE catalog_ingest_queue
                    SET raw_upc = ?, updated_at = ?
                    WHERE vendor = ? AND gtin14 = ? AND (raw_upc IS NULL OR LENGTH(TRIM(raw_upc)) < 11)
                """, (raw_upc, now_iso, VENDOR_NAME, gtin14))
                backfilled_upcs += upd.rowcount

        conn.commit()
        conn.close()
        if backfilled_upcs:
            logger.info("Backfilled %d missing raw_upc values into existing Atlantic Spice queue rows.", backfilled_upcs)
        return inserted
    except Exception as exc:
        logger.warning(f"SQLite catalog_ingest_queue registration skipped: {exc}")
        return 0


def flush_outputs(approved_records: List[Dict[str, Any]], rejected_records: List[Dict[str, str]]) -> int:
    if rejected_records:
        pd.DataFrame(rejected_records).drop_duplicates(subset=["url"]).to_csv(REJECT_LOG_CSV, index=False)

    if approved_records:
        df_new = pd.DataFrame(approved_records)
        dfs = [df_new]
        if NORM_PQ.exists():
            try:
                old_df = pd.read_parquet(NORM_PQ)
                if "mpn" in old_df.columns and "title" in old_df.columns:
                    dfs.append(old_df)
            except Exception:
                pass
        df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn", "title"], keep="first")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        return len(df)
    return 0


def run_atlantic_spice_ingestion(
    max_items: int = 0,
    freight_per_unit: float = 0.65,
    delay_sec: float = 0.4,
    keepa_pages: int = 3,
    skip_pipeline: bool = False,
    match_only: bool = False,
) -> Tuple[int, bool]:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another AtlanticSpiceScraper instance is already active; skipping.")
        lock_fp.close()
        return 0, False

    try:
        blocked_brands, blocked_multi = load_blocked_brands()
        approved_records: List[Dict[str, Any]] = []
        rejected_records: List[Dict[str, str]] = []

        if match_only:
            if not NORM_PQ.exists():
                logger.error("No existing parquet found at %s for --match-only.", NORM_PQ)
                return 0, False
            approved_records = pd.read_parquet(NORM_PQ).to_dict(orient="records")
            logger.info("--match-only: Loaded %d existing Atlantic Spice rows; running candidate_cache match...", len(approved_records))
            cache_leads = match_catalog_against_candidate_cache(approved_records, blocked_brands, blocked_multi)
            return len(cache_leads), any(bool(normalize_upc(r.get("upc"))) for r in approved_records)

        logger.info(f"Fetching Atlantic Spice sitemap (v3.8): {SITEMAP_URL}")
        session = create_atlantic_session()

        resp = get_with_backoff(session, SITEMAP_URL, timeout=30)
        if resp is not None and resp.status_code == 200:
            try:
                root = ET.fromstring(resp.content)
                product_urls = [
                    (loc.text or "").strip()
                    for loc in root.findall(".//ns:loc", XML_NS)
                    if "_p_" in (loc.text or "").lower() and "_c_" not in (loc.text or "").lower()
                ]
                product_urls = list(dict.fromkeys(product_urls))
                target_urls = product_urls[:max_items] if max_items > 0 else product_urls
                logger.info(f"Discovered {len(product_urls)} product URLs in sitemap. Harvesting {len(target_urls)} live SKUs...")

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
                    time.sleep(delay_sec + random.uniform(0.05, 0.15))
            except Exception as err:
                logger.warning(f"Atlantic Spice sitemap parse notice: {err}")

        final_cnt = flush_outputs(approved_records, rejected_records)
        if final_cnt > 0:
            enq = enqueue_to_sqlite(approved_records)
            logger.info(f"Saved {final_cnt} verified Atlantic Spice SKUs (enqueued {enq} into SQLite queue)")
        elif NORM_PQ.exists():
            try:
                approved_records = pd.read_parquet(NORM_PQ).to_dict(orient="records")
                logger.info(f"Loaded {len(approved_records)} existing Atlantic Spice catalog rows from {NORM_PQ}.")
            except Exception:
                pass

        has_any_upc = any(bool(normalize_upc(r.get("upc"))) for r in approved_records)
        if skip_pipeline:
            logger.info("--skip-pipeline enabled; exiting after enqueue.")
            return len(approved_records), has_any_upc

        cache_leads = match_catalog_against_candidate_cache(approved_records, blocked_brands, blocked_multi)
        keepa_leads = run_atlantic_keepa_finder(blocked_brands, blocked_multi, pages=keepa_pages)
        all_leads = cache_leads + keepa_leads
        to_push = [l for l in all_leads if l.get("status") != "QUARANTINED_PACK_CHECK"]
        if to_push:
            post_leads_safe(to_push)
            logger.info(
                f"Saved & synced {len(to_push)} Atlantic Spice leads "
                f"({len(cache_leads)} catalog matches + {len(keepa_leads)} Keepa discoveries | "
                f"{len(all_leads) - len(to_push)} quarantined)."
            )

        return len(approved_records) + len(all_leads), has_any_upc
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def trigger_downstream_match_and_sync(has_any_upc: bool = False):
    logger.info("Triggering downstream matchers and Google Sheets sync for Atlantic Spice...")
    pipeline_cmds: List[List[str]] = []
    if has_any_upc:
        pipeline_cmds.append([
            sys.executable,
            str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
            "--vendors", VENDOR_NAME,
            "--max-rows", "5000",
        ])
    pipeline_cmds.extend([
        [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
        [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
    ])
    for cmd in pipeline_cmds:
        script_path = Path(cmd[1])
        if script_path.exists():
            logger.info(f"Running {script_path.name}...")
            subprocess.run(cmd, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Atlantic Spice Live Product Scraper + Title/Keepa Matcher v3.8")
    parser.add_argument("--max-items", type=int, default=0, help="Max product pages to crawl (0 = all)")
    parser.add_argument("--freight-per-unit", type=float, default=0.65, help="Estimated inbound freight per unit")
    parser.add_argument("--delay", type=float, default=0.4, help="Delay in seconds between requests")
    parser.add_argument("--keepa-pages", type=int, default=3, help="Keepa Finder discovery pages")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--match-only", action="store_true", help="Skip crawl/Keepa and run candidate_cache match against existing parquet")
    args = parser.parse_args()

    count, has_upcs = run_atlantic_spice_ingestion(
        max_items=args.max_items,
        freight_per_unit=args.freight_per_unit,
        delay_sec=args.delay,
        keepa_pages=args.keepa_pages,
        skip_pipeline=args.skip_pipeline,
        match_only=args.match_only,
    )
    if args.run_pipeline and not args.skip_pipeline and not args.match_only and count > 0:
        trigger_downstream_match_and_sync(has_any_upc=has_upcs)
    sys.exit(0)
