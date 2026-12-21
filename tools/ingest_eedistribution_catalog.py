#!/usr/bin/env python3
"""
tools/ingest_eedistribution_catalog.py (v3.6 — MPN-First + Ingest Hygiene + raw_upc Backfill + Smart SP-API Hook)
-----------------------------------------------------------------------------------------------------------------
Full-Catalog Authenticated EE Distribution All-Brand & Strict Marketplace-Restriction Scraper:
- Authenticates via POST https://www.eedistribution.com/Account/Login with `__RequestVerificationToken`
  using universal `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS` (with optional `EE_DIST_EMAIL` / `EE_DIST_PASSWORD` fallback).
- Fail-closed authentication guard (aborts immediately if login fails so restricted items are never misclassified).
- Auto-discovers ALL sellable brand slugs on eedistribution.com when `--all-brands` is passed
  (or no `--brands` restriction is specified), filtered by NFD-normalized IP blocklist.
- Enforces the 5-Layer 3rd-Party / Amazon / eBay Restriction Detector on both listing cards and PDPs.
- Policy aligned with v3.3 matcher & v20.86 sheet pusher:
  * UPC is a BONUS (`HAS_UPC`), NOT a requirement — rows pass cleanly via MPN/SKU (`ORDER_BY_MPN`).
  * Ingest hygiene: `clean_title()` (`html.unescape()` + shipping-warning strip) and 13->12 EAN->UPC normalization.
- Exports canonical `incoming/EEDistribution_Catalog.csv`, `indexed/EEDistribution_Catalog.csv`, and
  `indexed/eedistribution_normalized.csv/.parquet`, and registers SKUs in SQLite `catalog_ingest_queue`
  with `raw_upc` backfill.
- Smart SP-API hook: only calls `spapi_upc_matcher.py --vendors EEDISTRIBUTION` when UPCs actually exist,
  then `auto_cross_catalog_matcher_daemon.py --run-once` and `push_full_backlog_to_sheet.py --batch-size 75`.
"""

import argparse
import fcntl
import html as html_lib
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
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "EEDISTRIBUTION"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] EEDistIngest: %(message)s"
)
logger = logging.getLogger("EEDistIngest")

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

OUT_CSV = INCOMING_DIR / "EEDistribution_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "EEDistribution_Catalog.csv"
NORM_CSV = INDEXED_DIR / "eedistribution_normalized.csv"
NORM_PQ = INDEXED_DIR / "eedistribution_normalized.parquet"
REJECT_LOG_CSV = DATA_DIR / "reports" / "ee_marketplace_restricted_skipped.csv"
REJECT_LOG_CSV.parent.mkdir(parents=True, exist_ok=True)
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
INGEST_LOCK = Path("/tmp/ingest_eedistribution.lock")

BASE_URL = "https://www.eedistribution.com"
HOME_URL = f"{BASE_URL}/"
LOGIN_POST_URL = f"{BASE_URL}/Account/Login"

DISTRIBUTOR_USER = (
    os.getenv("DISTRIBUTOR_USER")
    or os.getenv("DISTRIBUTOR_EMAIL")
    or os.getenv("EE_DIST_EMAIL")
    or os.getenv("EE_USER")
    or ""
).strip().strip('"').strip("'")
DISTRIBUTOR_PASS = (
    os.getenv("DISTRIBUTOR_PASS")
    or os.getenv("DISTRIBUTOR_PASSWORD")
    or os.getenv("EE_DIST_PASSWORD")
    or os.getenv("EE_PASS")
    or ""
).strip().strip('"').strip("'")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

EE_RESTRICTION_PATTERNS = [
    r"not\s+(?:eligible|allowed|permitted|authorized|approved)\s+(?:for|to\s+sell\s+on|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"no\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"(?:amazon|ebay|3rd\s*party|third\s*party)\s+(?:sales\s+)?(?:are\s+)?(?:not\s+allowed|not\s+permitted|not\s+eligible|prohibited|restricted|forbidden|blocked)",
    r"prohibited\s+(?:from|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"restricted\s+(?:from|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"brick\s*(?:&|and)\s*mortar\s+(?:stores?\s+)?only",
    r"physical\s+retail\s+store(?:front)?\s+only",
    r"amazon\s+restriction",
    r"ebay\s+restriction",
    r"3rd\s*party\s+marketplace\s+restriction",
    r"third\s*party\s+marketplace\s+restriction",
    r"cannot\s+be\s+(?:sold|listed)\s+on\s+(?:amazon|ebay|3rd\s*party|third\s*party)",
    r"may\s+not\s+be\s+(?:sold|listed)\s+on\s+(?:amazon|ebay|3rd\s*party|third\s*party)",
]

EE_WHITELIST_OVERRIDE = {
    "FUNKO", "HASBRO", "MATTEL", "BANDAI", "MCFARLANE TOYS", "NECA",
    "SPIN MASTER", "JAZWARES", "DIAMOND SELECT", "SUPER7", "LOUNGEFLY",
    "MEZCO", "KOTOBUKIYA", "GOOD SMILE", "GOOD SMILE COMPANY", "MONOGRAM",
    "ABYSSE", "BANPRESTO", "TAMASHII NATIONS", "HOT TOYS", "JAKKS PACIFIC",
    "PLAYMATES", "TRICK OR TREAT STUDIOS", "WIZKIDS", "RAVENSBURGER",
    "ULTRA PRO", "KONAMI", "GUND", "BIOWORLD", "PALADONE", "YOUTOOZ",
    "KIDROBOT", "BEAST KINGDOM", "IRON STUDIOS", "SIDESHOW", "SQUARE ENIX"
}

DEFAULT_SEED_BRAND_SLUGS = [
    "funko", "hasbro", "mattel", "bandai", "mcfarlane-toys", "neca",
    "spin-master", "jazwares", "diamond-select", "super7", "loungefly",
    "mezco", "kotobukiya", "good-smile-company", "monogram", "abysse",
    "banpresto", "tamashii-nations", "hot-toys", "jakks-pacific",
    "playmates", "trick-or-treat-studios", "wizkids", "ravensburger",
    "ultra-pro", "konami", "gund", "bioworld", "paladone", "youtooz",
    "kidrobot", "beast-kingdom", "iron-studios", "sideshow", "square-enix",
    "aquarius", "usaopoly", "the-noble-collection", "factory-entertainment",
    "enesco", "department-56", "schleich", "papo", "safari-ltd", "melissa-and-doug"
]


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html_lib.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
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
    blocked -= EE_WHITELIST_OVERRIDE
    multi_word = [b for b in sorted(blocked) if len(b) >= 5]
    return blocked, multi_word


def is_brand_blocked(brand: str, blocked: Set[str], multi_word: List[str]) -> bool:
    b = norm_brand(brand)
    if not b or len(b) < 3:
        return True
    if b in EE_WHITELIST_OVERRIDE:
        return False
    if b in blocked:
        return True
    for entry in multi_word:
        if b == entry or b.startswith(entry + " ") or (" " + entry) in b:
            return True
    return False


def get_with_backoff(session: requests.Session, url: str, timeout: int = 25) -> Optional[requests.Response]:
    for attempt in range(1, 5):
        try:
            resp = session.get(url, timeout=timeout, allow_redirects=True)
            if resp.status_code == 429:
                wait_s = 12 * attempt
                logger.warning(f"Rate limited (HTTP 429) on {url} — sleeping {wait_s}s before retry {attempt}/4...")
                time.sleep(wait_s)
                continue
            return resp
        except Exception as exc:
            logger.warning(f"Request error ({url}): {exc}")
            time.sleep(3 * attempt)
    return None


def create_authenticated_session() -> requests.Session:
    if not DISTRIBUTOR_USER or not DISTRIBUTOR_PASS:
        raise RuntimeError(
            "FAIL-CLOSED: Missing DISTRIBUTOR_USER/DISTRIBUTOR_PASS (or EE_DIST_EMAIL/EE_DIST_PASSWORD) in environment variables."
        )

    session = requests.Session()
    session.headers.update(HEADERS)

    resp = session.get(HOME_URL, timeout=25)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    login_form = None
    for form in soup.find_all("form"):
        action = str(form.get("action") or "")
        if "/account/login" in action.lower():
            login_form = form
            break

    payload: Dict[str, str] = {}
    target_scope = login_form if login_form is not None else soup
    for inp in target_scope.find_all("input"):
        name = inp.get("name")
        if name:
            payload[name] = inp.get("value", "")

    payload["AccNumOrEmail"] = DISTRIBUTOR_USER
    payload["Password"] = DISTRIBUTOR_PASS
    payload["RememberMe"] = "true"
    payload.setdefault("ReturnUrl", "/")

    post_headers = {
        "Referer": HOME_URL,
        "Origin": BASE_URL,
    }
    post_resp = session.post(LOGIN_POST_URL, data=payload, headers=post_headers, timeout=25, allow_redirects=True)
    body_lower = post_resp.text.lower()

    is_logged_in = (
        any(tok in body_lower for tok in ("logout", "log out", "sign out", "my account", "account/orders", "account/logout"))
        and "accnumoremail" not in body_lower
    )
    if not is_logged_in:
        check_resp = session.get(HOME_URL, timeout=20)
        check_lower = check_resp.text.lower()
        is_logged_in = any(tok in check_lower for tok in ("logout", "log out", "sign out", "account/logout"))

    if not is_logged_in:
        raise RuntimeError(
            f"FAIL-CLOSED: EE Distribution /Account/Login authentication failed for {DISTRIBUTOR_USER}. "
            "Refusing to scrape unauthenticated pages where marketplace restrictions may be hidden."
        )

    logger.info(f"Authenticated EE Distribution wholesale session verified ({DISTRIBUTOR_USER}) via /Account/Login.")
    return session


def discover_all_ee_brand_slugs(
    session: requests.Session,
    blocked_brands: Set[str],
    blocked_multi: List[str],
) -> List[str]:
    discovered: List[str] = []
    seen: Set[str] = set()

    for directory_url in (f"{BASE_URL}/brands", f"{BASE_URL}/s/brands/c", HOME_URL):
        resp = get_with_backoff(session, directory_url, timeout=25)
        if not resp or resp.status_code != 200:
            continue
        soup = BeautifulSoup(resp.text, "html.parser")
        for a in soup.select("a[href*='/s/'][href$='/c'], a[href*='/s/'][href*='/c?']"):
            href = a.get("href", "").strip()
            m = re.search(r"/s/([a-z0-9-]+)/c", href, re.IGNORECASE)
            if not m:
                continue
            slug = m.group(1).lower()
            if slug in ("brands", "new-releases", "hot-off-the-truck", "sale", "clearance", "in-stock"):
                continue
            brand_label = slug.replace("-", " ").upper()
            if is_brand_blocked(brand_label, blocked_brands, blocked_multi):
                continue
            if slug not in seen:
                seen.add(slug)
                discovered.append(slug)

    for fallback_slug in DEFAULT_SEED_BRAND_SLUGS:
        s = fallback_slug.lower()
        brand_label = s.replace("-", " ").upper()
        if s not in seen and not is_brand_blocked(brand_label, blocked_brands, blocked_multi):
            seen.add(s)
            discovered.append(s)

    logger.info(f"Discovered {len(discovered)} sellable EE Distribution brand slugs (post-IP shield).")
    return discovered


def check_ee_marketplace_eligibility(soup: BeautifulSoup, raw_html: str) -> Tuple[bool, str]:
    alert_selectors = [
        ".restriction", ".restrictions", ".marketplace-restriction",
        ".product-restrictions", ".alert-warning", ".alert-danger",
        ".notice", ".warning", "[class*='restrict']", "[id*='restrict']",
        "[data-restriction]", "[data-marketplace]"
    ]
    for sel in alert_selectors:
        for el in soup.select(sel):
            txt = " ".join(el.get_text(" ", strip=True).split())
            if not txt:
                continue
            for pat in EE_RESTRICTION_PATTERNS:
                if re.search(pat, txt, re.IGNORECASE):
                    return False, f"Layer1 Badge/Alert: {txt[:130]}"

    for el in soup.select("[title], [aria-label], [data-original-title], img[alt]"):
        tip = " ".join(
            f"{el.get('title', '')} {el.get('aria-label', '')} {el.get('data-original-title', '')} {el.get('alt', '')}".split()
        )
        if not tip:
            continue
        for pat in EE_RESTRICTION_PATTERNS:
            if re.search(pat, tip, re.IGNORECASE):
                return False, f"Layer2 Tooltip/Icon: {tip[:130]}"

    for row in soup.select("tr, li, dl, .spec-row, .product-attribute, .attribute-row"):
        row_txt = " ".join(row.get_text(" ", strip=True).split())
        if not row_txt or len(row_txt) > 240:
            continue
        if re.search(r"\b(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)\b", row_txt, re.IGNORECASE):
            if re.search(r"\b(?:no|not\s+allowed|not\s+eligible|not\s+permitted|prohibited|restricted|blocked|ineligible|brick\s*(?:&|and)\s*mortar)\b", row_txt, re.IGNORECASE):
                return False, f"Layer3 Spec Row: {row_txt[:130]}"

    visible_text = " ".join(soup.get_text(" ", strip=True).split())
    for pat in EE_RESTRICTION_PATTERNS:
        m = re.search(pat, visible_text, re.IGNORECASE)
        if m:
            start = max(0, m.start() - 35)
            end = min(len(visible_text), m.end() + 55)
            return False, f"Layer4 Page Text: {visible_text[start:end]}"

    if re.search(
        r'"(?:amazonRestricted|ebayRestricted|thirdPartyRestricted|marketplaceRestricted|noAmazon|noEbay|noThirdParty)"\s*:\s*(?:true|1|"true"|"yes")',
        raw_html,
        re.IGNORECASE,
    ):
        return False, "Layer5 JSON State Flag: marketplaceRestricted=true"

    if re.search(
        r'"(?:amazonAllowed|thirdPartyAllowed|ebayAllowed|eligibleForAmazon)"\s*:\s*(?:false|0|"false"|"no")',
        raw_html,
        re.IGNORECASE,
    ):
        return False, "Layer5 JSON State Flag: marketplaceAllowed=false"

    return True, "ALLOWED_3RD_PARTY"


def discover_brand_product_urls(
    session: requests.Session,
    brand_slug: str,
    max_pages: int = 0,
    rejected_records: Optional[List[Dict[str, str]]] = None,
) -> List[str]:
    urls: List[str] = []
    seen_urls: Set[str] = set()
    page_limit = 100 if max_pages <= 0 else max_pages
    for page in range(1, page_limit + 1):
        list_url = f"{BASE_URL}/s/{brand_slug}/c" if page == 1 else f"{BASE_URL}/s/{brand_slug}/c?page={page}"
        r = get_with_backoff(session, list_url, timeout=25)
        if r is None or r.status_code != 200 or "/Error/NotFound" in r.url:
            break

        soup = BeautifulSoup(r.text, "html.parser")
        found_on_page = 0

        for a in soup.select("a[href*='/product/']"):
            href = a.get("href", "").strip()
            if "/product/" not in href:
                continue
            full = urljoin(BASE_URL, href.split("?")[0])
            if full in seen_urls:
                continue
            seen_urls.add(full)

            parent_card = a.find_parent(["div", "li", "article"])
            card_restricted = False
            if parent_card:
                card_txt = " ".join(parent_card.get_text(" ", strip=True).split())
                if len(card_txt) < 500:
                    for pat in EE_RESTRICTION_PATTERNS:
                        if re.search(pat, card_txt, re.IGNORECASE):
                            card_restricted = True
                            if rejected_records is not None:
                                rejected_records.append({
                                    "sku": full.rstrip("/").split("/")[-1].upper(),
                                    "url": full,
                                    "reason": f"Grid Card Badge: {card_txt[:120]}"
                                })
                            break

            if not card_restricted:
                urls.append(full)
                found_on_page += 1

        if found_on_page == 0:
            break
        time.sleep(1.5)
    return urls


def parse_ee_product_page(
    url: str,
    session: requests.Session,
    blocked_brands: Set[str],
    blocked_multi: List[str],
    freight_per_unit: float,
    in_stock_only: bool = True,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, str]]]:
    resp = get_with_backoff(session, url, timeout=25)
    if resp is None or resp.status_code != 200:
        return None, None

    raw_html = resp.text
    soup = BeautifulSoup(raw_html, "html.parser")

    if "logout" not in raw_html.lower() and "log out" not in raw_html.lower() and "sign out" not in raw_html.lower():
        logger.warning(f"Session lost on {url} — skipping.")
        return None, None

    allowed, reason = check_ee_marketplace_eligibility(soup, raw_html)
    sku_from_url = url.rstrip("/").split("/")[-1].upper()
    if not allowed:
        return None, {"sku": sku_from_url, "url": url, "reason": reason}

    page_text = soup.get_text("\n", strip=True)
    if in_stock_only and "In Stock Now" not in page_text:
        return None, None

    title, brand, mpn, upc, raw_price = "", "", sku_from_url, "", 0.0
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
                    brand = str(b_val.get("name") if isinstance(b_val, dict) else b_val or "").strip()
                    mpn = str(it.get("sku") or it.get("mpn") or sku_from_url).strip()
                    raw_upc = str(it.get("gtin12") or it.get("gtin13") or it.get("gtin14") or it.get("gtin") or it.get("upc") or "")
                    upc = normalize_upc(raw_upc)
                    offers = it.get("offers", {})
                    if isinstance(offers, dict):
                        raw_price = float(offers.get("price", 0.0) or 0.0)
                    elif isinstance(offers, list) and offers:
                        raw_price = float(offers[0].get("price", 0.0) or 0.0)
                    break
        except Exception:
            continue

    if not title:
        h1 = soup.find("h1")
        title = clean_title(h1.get_text(strip=True)) if h1 else ""

    if not brand:
        b_el = soup.select_one(".brand-name, [itemprop='brand'], .manufacturer")
        brand = b_el.get_text(strip=True) if b_el else ""

    if not brand and title:
        for known in EE_WHITELIST_OVERRIDE:
            if known in title.upper():
                brand = known
                break

    if not brand or is_brand_blocked(brand, blocked_brands, blocked_multi):
        return None, None

    pack_qty = 1
    m_tier = re.search(r"\b(\d+)\s+pieces?\s*\(1\s*case\)\s*:\s*\$([0-9,]+\.[0-9]{2})", page_text, re.IGNORECASE)
    if m_tier:
        q_val = int(m_tier.group(1))
        c_val = float(m_tier.group(2).replace(",", ""))
        if 1 <= q_val <= 48 and c_val > 0:
            pack_qty = q_val
            raw_price = c_val
    else:
        m_case = re.search(
            r"(?:case\s*(?:of|pack|qty)|master\s*carton|pack\s*of)\s*:?\s*(\d+)|\b(\d+)\s*(?:pcs|pieces|units)\s*/\s*case\b",
            f"{title} {page_text[:1500]}",
            re.IGNORECASE,
        )
        if m_case:
            qty_val = int(m_case.group(1) or m_case.group(2))
            if 1 < qty_val <= 48:
                pack_qty = qty_val

        if raw_price <= 0:
            for sel in (".your-price", ".wholesale-price", ".product-price", ".price", "[data-price]"):
                p_el = soup.select_one(sel)
                if p_el:
                    m = re.search(r"\$([0-9,]+\.[0-9]{2})", p_el.get_text())
                    if m:
                        raw_price = float(m.group(1).replace(",", ""))
                        if raw_price > 0:
                            break

    if not upc:
        m_upc = re.search(r"\b(?:UPC|GTIN)\s*:?\s*([0-9]{11,14})\b", page_text, re.IGNORECASE | re.MULTILINE)
        if not m_upc:
            m_upc = re.search(r"\b(?:UPC|GTIN)[^0-9]{0,25}([0-9]{11,14})\b", raw_html, re.IGNORECASE | re.DOTALL)
        if m_upc:
            upc = normalize_upc(m_upc.group(1))

    if not title or raw_price <= 0:
        return None, None

    m_wt = re.search(r"\b(\d+(?:\.\d+)?)\s*(?:lbs?|pounds?)\b", raw_html, re.IGNORECASE)
    if m_wt and float(m_wt.group(1)) > 45.0:
        return None, None

    unit_cogs = round((raw_price / pack_qty) + freight_per_unit, 2)
    gtin14 = upc.zfill(14) if upc else ""
    mpn_up = mpn.upper()
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_up)

    return {
        "vendor": "EE DISTRIBUTION",
        "brand": norm_brand(brand),
        "sku": mpn_up,
        "mpn": mpn_up,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc,
        "upc_gtin14": gtin14,
        "gtin14": gtin14,
        "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
        "title": title[:180],
        "wholesale_cost": unit_cogs,
        "unit_cost": unit_cogs,
        "case_cost": round(raw_price, 2),
        "uom": "EA",
        "pack_qty": pack_qty,
        "case_qty": pack_qty,
        "in_stock": "YES",
        "marketplace_status": "ALLOWED_3RD_PARTY",
        "direct_url": url,
    }, None


def enqueue_records_to_sqlite(records: List[Dict[str, Any]]) -> int:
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
    backfilled_upcs = 0

    for r in records:
        if str(r.get("marketplace_status", "")).upper() not in ("", "ALLOWED_3RD_PARTY"):
            continue
        raw_upc = normalize_upc(r.get("upc"))
        mpn = str(r.get("mpn") or "").strip().upper()
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        try:
            cost = float(str(r.get("wholesale_cost") or r.get("unit_cost") or 0).replace("$", "").replace(",", ""))
        except ValueError:
            cost = 0.0
        if cost <= 0.05:
            continue

        try:
            pack_qty = max(1, int(float(r.get("pack_qty") or 1)))
        except ValueError:
            pack_qty = 1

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
            round(cost, 4),
            pack_qty,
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
        logger.info(f"Backfilled {backfilled_upcs:,} missing raw_upc values into existing EE Distribution queue rows.")
    return inserted


def flush_outputs(approved_records: List[Dict[str, Any]], rejected_records: List[Dict[str, str]]) -> int:
    if rejected_records:
        pd.DataFrame(rejected_records).drop_duplicates(subset=["url"]).to_csv(REJECT_LOG_CSV, index=False)

    if approved_records:
        df_new = pd.DataFrame(approved_records)
        dfs = [df_new]
        if NORM_PQ.exists():
            try:
                dfs.append(pd.read_parquet(NORM_PQ))
            except Exception:
                pass
        elif OUT_CSV.exists():
            try:
                dfs.append(pd.read_csv(OUT_CSV))
            except Exception:
                pass

        df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn"], keep="first")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        enq = enqueue_records_to_sqlite(df.to_dict(orient="records"))
        if enq > 0:
            logger.info(f"Enqueued {enq:,} new EE Distribution SKUs into SQLite catalog_ingest_queue.")
        return len(df)
    return 0


def run_ee_ingestion(
    brands: Optional[List[str]] = None,
    all_brands: bool = True,
    max_pages: int = 0,
    max_pdps_per_brand: int = 0,
    freight_per_unit: float = 0.85,
    in_stock_only: bool = True,
    pdp_delay: float = 2.2,
) -> Tuple[int, bool]:
    session = create_authenticated_session()
    blocked_brands, blocked_multi = load_blocked_brands()

    if all_brands or not brands:
        target_brands = discover_all_ee_brand_slugs(session, blocked_brands, blocked_multi)
    else:
        target_brands = brands

    all_urls: List[str] = []
    rejected_records: List[Dict[str, str]] = []

    for b in target_brands:
        logger.info(f"Scanning EE Distribution listings for brand: {b}")
        b_urls = discover_brand_product_urls(session, b, max_pages=max_pages, rejected_records=rejected_records)
        if max_pdps_per_brand > 0:
            b_urls = b_urls[:max_pdps_per_brand]
        if b_urls:
            logger.info(f"  -> Queued {len(b_urls):,} candidate product URLs for '{b}'")
        all_urls.extend(b_urls)

    all_urls = list(dict.fromkeys(all_urls))
    logger.info(f"Inspecting {len(all_urls):,} EE Distribution PDPs across {len(target_brands)} brands with 5-Layer 3rd-Party Shield ({pdp_delay}s pacing)...")

    approved_records: List[Dict[str, Any]] = []

    try:
        for idx, url in enumerate(all_urls, 1):
            rec, rej = parse_ee_product_page(
                url, session, blocked_brands, blocked_multi, freight_per_unit, in_stock_only=in_stock_only
            )
            if rec:
                approved_records.append(rec)
                if len(approved_records) % 10 == 0:
                    saved_cnt = flush_outputs(approved_records, rejected_records)
                    logger.info(f"[{idx:,}/{len(all_urls):,}] Verified {len(approved_records):,} EE SKUs (total on disk: {saved_cnt:,})...")
            elif rej:
                rejected_records.append(rej)
                logger.info(f"[EXCLUDED - MARKETPLACE RESTRICTED] {rej['sku']} -> {rej['reason']}")
            time.sleep(pdp_delay)
    finally:
        final_cnt = flush_outputs(approved_records, rejected_records)
        if rejected_records:
            logger.info(f"Saved {len(rejected_records):,} excluded EE restricted SKUs -> {REJECT_LOG_CSV}")
        if final_cnt > 0:
            logger.info(f"Saved {final_cnt:,} verified 3rd-party-eligible EE Distribution SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ}")

    has_any_upc = any(bool(normalize_upc(r.get("upc"))) for r in approved_records)
    return len(approved_records), has_any_upc


def trigger_downstream_match_and_sync(has_any_upc: bool = False):
    logger.info("Triggering downstream matchers and Google Sheets backlog sync for EE Distribution...")
    pipeline_cmds: List[List[str]] = []
    if has_any_upc:
        pipeline_cmds.append([
            sys.executable,
            str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
            "--vendors", VENDOR_NAME,
            "--max-rows", "15000",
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
    parser = argparse.ArgumentParser(description="Authenticated EE Distribution Full-Catalog Scraper v3.6 with 5-Layer Marketplace Gate")
    parser.add_argument(
        "--brands",
        nargs="+",
        default=None,
        help="Optional explicit brand slugs (defaults to auto-discovering ALL sellable brands on eedistribution.com)"
    )
    parser.add_argument("--all-brands", action="store_true", help="Auto-discover and crawl ALL sellable brands on eedistribution.com")
    parser.add_argument("--max-pages", type=int, default=0, help="Max pagination pages per brand (0 = unlimited up to 100 pages)")
    parser.add_argument("--max-pdps-per-brand", type=int, default=0, help="Max PDPs to inspect per brand (0 = unlimited)")
    parser.add_argument("--freight-per-unit", type=float, default=0.85, help="Estimated inbound freight per unit")
    parser.add_argument("--pdp-delay", type=float, default=2.2, help="Delay in seconds between PDP requests (avoids 429)")
    parser.add_argument("--include-preorders", action="store_true", help="Include pre-order items as well as In Stock Now")
    parser.add_argument("--enqueue-existing", action="store_true", help="Immediately enqueue existing EEDistribution_Catalog.csv into catalog_ingest_queue without re-scraping")
    parser.add_argument("--run-pipeline", action="store_true", help="Run Cross-Catalog Matcher and Google Sheets sync after scraping")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip SP-API/matcher/sheet sync)")
    args = parser.parse_args()

    lock_fp = open(INGEST_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another EEDistIngest instance is already active; skipping.")
        lock_fp.close()
        sys.exit(0)

    try:
        if args.enqueue_existing and OUT_CSV.exists():
            existing_rows = pd.read_csv(OUT_CSV, dtype=str).fillna("").to_dict(orient="records")
            added = enqueue_records_to_sqlite(existing_rows)
            logger.info(f"Enqueued {added:,} existing EE Distribution SKUs from {OUT_CSV} into catalog_ingest_queue.")
            sys.exit(0)

        use_all = args.all_brands or (not args.brands)
        count, has_upcs = run_ee_ingestion(
            brands=args.brands,
            all_brands=use_all,
            max_pages=args.max_pages,
            max_pdps_per_brand=args.max_pdps_per_brand,
            freight_per_unit=args.freight_per_unit,
            in_stock_only=(not args.include_preorders),
            pdp_delay=args.pdp_delay,
        )
        if not args.skip_pipeline and count > 0:
            trigger_downstream_match_and_sync(has_any_upc=has_upcs)
        sys.exit(0)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass
