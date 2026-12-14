#!/usr/bin/env python3
"""
tools/scrape_petedge.py (v3.1 — BossPetEdge B2B Auth + Product Sitemap + Playwright Fallback + DB Queue)
-----------------------------------------------------------------------------------------------------
- Auto-resolves active PetEdge B2B domain (`bosspetedge.com` / `petedge.com` after redirects) and
  authenticates via Magento form_key POST with automatic headless Playwright `:visible` locator fallback.
- Filters sitemaps specifically for `.html` product pages (`product_sitemap` / `.html` URLs) so
  category pages never pollute the product queue.
- Extracts UPC/GTIN/MPN, JSON-LD, Magento tier pricing, and active `/current-promotions` discounts.
- Filters IP-blocked brands, writes `incoming/PetEdge_Catalog.csv` + `indexed/PetEdge_Catalog.csv`,
  registers SKUs directly in `hunter_engine.db` (`catalog_ingest_queue`), and chains normalizer/UPC hunter.
"""

import os
import re
import sys
import csv
import json
import time
import shutil
import random
import logging
import argparse
import sqlite3
import subprocess
import unicodedata
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Dict, List, Optional, Set, Any, Tuple
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_CSV = INCOMING_DIR / "PetEdge_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "PetEdge_Catalog.csv"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"

DEFAULT_DOMAINS = [
    os.getenv("PETEDGE_BASE_URL", "").strip().rstrip("/"),
    "https://www.bosspetedge.com",
    "https://www.petedge.com",
]
PETEDGE_EMAIL = (os.getenv("PETEDGE_EMAIL") or os.getenv("PETEDGE_USER") or os.getenv("DISTRIBUTOR_USER") or "").strip()
PETEDGE_PASSWORD = (os.getenv("PETEDGE_PASSWORD") or os.getenv("PETEDGE_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

CATEGORY_PATHS = [
    "/grooming/all-grooming.html",
    "/grooming/shampoos-conditioners.html",
    "/grooming/clippers-blades.html",
    "/grooming/shears.html",
    "/grooming/grooming-tools.html",
    "/grooming/dryers.html",
    "/dog/toys.html",
    "/dog/treats-chews.html",
    "/dog/collars-leashes-harnesses.html",
    "/dog/crates-kennels.html",
    "/dog/beds-mats.html",
    "/cat.html",
    "/health-wellness.html",
    "/flea-tick.html",
    "/sale-clearance.html",
    "/grooming/all-grooming",
    "/grooming-tools",
    "/dog-toys",
    "/dog-treats-chews",
    "/dog-collars-leashes",
    "/cat-supplies",
    "/health-wellness",
    "/flea-tick",
    "/sale-clearance",
]

KNOWN_PETEDGE_BRANDS = [
    "Master Equipment", "Master Grooming Tools", "Top Performance", "Zanies",
    "Fresh 'n Clean", "Bio-Groom", "ProSelect", "Ikaria", "MetroVac",
    "Artero", "Geib", "TropiClean", "Millers Forge", "Petlift",
    "Groomer's Best", "Groomers Edge", "Davis", "Earthbath", "Nootie",
    "Warren London", "Kenchii", "Miracle Care", "Resco", "Dubl Duck",
    "Oster", "Andis", "Wahl", "Chris Christensen", "Espree", "Nature's Specialties",
    "Kelco", "SynergyLabs", "Veterinary Formula", "Sentry", "Adams",
]

NON_PRODUCT_SLUGS = {
    "blog", "catalogsearch", "customer", "checkout", "wishlist", "compare",
    "privacy-policy", "terms-and-conditions", "contact", "about-us",
    "petedge-catalogs", "become-a-pet-supplies-retailer", "shipping-policies",
    "current-promotions", "brands", "quick-order", "sales", "static",
}

FIELDNAMES = [
    "vendor", "brand", "clean_mpn", "root_mpn", "gtin14", "upc_raw",
    "title", "unit_cost", "promo_unit_cost", "raw_cost", "regular_price",
    "is_on_sale", "sale_discount_pct", "tier_min_qty", "promo_note",
    "uom", "pack_qty", "source_url"
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] PetEdgeScraper: %(message)s"
)
logger = logging.getLogger("PetEdgeScraper")


def norm_upper(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    return re.sub(r"\s+", " ", s).strip()


def clean_alnum(text: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", norm_upper(text))


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (PRIMARY_IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_upper(b) for b in raw if isinstance(b, str) and b}
            elif isinstance(raw, dict):
                blocked |= {norm_upper(b) for b in raw.get("permanent_blocks", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(norm_upper(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_upper(entry.get("brand", "")))
        except Exception as exc:
            logger.warning(f"Failed loading IP blocklist: {exc}")
    return blocked


def is_brand_restricted(brand: str, blocked_brands: Set[str]) -> bool:
    b = norm_upper(brand)
    if not b or len(b) < 2:
        return False
    if b in blocked_brands:
        return True
    for restricted in blocked_brands:
        if len(restricted) >= 5 and (b.startswith(restricted + " ") or (" " + restricted) in b):
            return True
    return False


def infer_brand(title: str, explicit_brand: str = "") -> str:
    if explicit_brand and norm_upper(explicit_brand) not in {"PETEDGE", "BOSS PETEDGE", "UNKNOWN", "GENERIC", "NEW", "ALL"}:
        return explicit_brand.strip()
    t_low = title.lower()
    for candidate in KNOWN_PETEDGE_BRANDS:
        if candidate.lower() in t_low:
            return candidate
    first = title.split()[0].strip(",-:") if title.split() else ""
    return first if len(first) >= 3 else "PetEdge"


def parse_pack_qty(title: str) -> int:
    m = re.search(r"\b(?:pack\s*of\s*|pk\s*of\s*|\()(\d{1,3})\s*(?:pk|pack|ct|count|pc|pcs)?\b", title, re.I)
    if m:
        qty = int(m.group(1))
        if 2 <= qty <= 200:
            return qty
    return 1


def resolve_active_base_url(session: requests.Session) -> str:
    for candidate in DEFAULT_DOMAINS:
        if not candidate:
            continue
        try:
            resp = session.get(candidate, timeout=20, allow_redirects=True)
            if resp.status_code == 200:
                parsed = urlparse(resp.url)
                resolved = f"{parsed.scheme}://{parsed.netloc}".rstrip("/")
                logger.info(f"Resolved active PetEdge storefront: {resolved}")
                return resolved
        except Exception as exc:
            logger.debug(f"Domain probe failed for {candidate}: {exc}")
    return "https://www.bosspetedge.com"


def login_with_playwright(base_url: str, session: requests.Session) -> bool:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; skipping browser login fallback.")
        return False

    login_url = f"{base_url}/customer/account/login/"
    logger.info(f"Attempting headless Playwright B2B login at {login_url}...")
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"], viewport={"width": 1366, "height": 900})
            page = ctx.new_page()
            page.goto(login_url, wait_until="domcontentloaded", timeout=45000)
            page.wait_for_timeout(2000)

            email_loc = page.locator(
                'input[name="login[username]"]:visible, input#email:visible, input[type="email"]:visible'
            ).first
            pass_loc = page.locator(
                'input[name="login[password]"]:visible, input#pass:visible, input[type="password"]:visible'
            ).first
            submit_loc = page.locator(
                'button#send2:visible, button.action.login.primary:visible, button[type="submit"]:visible'
            ).first

            email_loc.fill(PETEDGE_EMAIL, timeout=15000)
            pass_loc.fill(PETEDGE_PASSWORD, timeout=15000)
            submit_loc.click(timeout=15000)
            page.wait_for_timeout(4500)

            current_url = page.url.lower()
            cookies = ctx.cookies()
            browser.close()

            if "/customer/account/login" in current_url:
                logger.error("Playwright PetEdge login remained on login page—verify credentials.")
                return False

            for c in cookies:
                session.cookies.set(c["name"], c["value"], domain=c.get("domain", ""), path=c.get("path", "/"))
            logger.info("Playwright PetEdge B2B login succeeded—session cookies transferred.")
            return True
    except Exception as exc:
        logger.error(f"Playwright login error: {exc}")
        return False


def login_magento_b2b(session: requests.Session, base_url: str) -> bool:
    if not PETEDGE_EMAIL or not PETEDGE_PASSWORD:
        logger.warning("PETEDGE_EMAIL / PETEDGE_PASSWORD not set; attempting unauthenticated crawl.")
        return False

    login_page_url = f"{base_url}/customer/account/login/"
    logger.info(f"Authenticating PetEdge B2B session as {PETEDGE_EMAIL} on {base_url}...")
    try:
        resp = session.get(login_page_url, timeout=25, allow_redirects=True)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            form = soup.select_one("form#login-form") or soup.find("form", action=re.compile(r"loginPost", re.I))
            post_url = urljoin(resp.url, form["action"]) if (form and form.get("action")) else f"{base_url}/customer/account/loginPost/"
            fk_input = (form.find("input", {"name": "form_key"}) if form else None) or soup.find("input", {"name": "form_key"})
            form_key = fk_input["value"].strip() if (fk_input and fk_input.get("value")) else session.cookies.get("form_key", "")

            payload = {
                "form_key": form_key,
                "login[username]": PETEDGE_EMAIL,
                "login[password]": PETEDGE_PASSWORD,
                "send": "",
            }
            session.post(
                post_url,
                data=payload,
                headers={"Referer": resp.url, "Origin": base_url, "Content-Type": "application/x-www-form-urlencoded"},
                timeout=25,
                allow_redirects=True,
            )
            acct_resp = session.get(f"{base_url}/customer/account/", timeout=25, allow_redirects=True)
            if acct_resp.status_code == 200 and "/customer/account/login" not in acct_resp.url.lower():
                logger.info("PetEdge B2B HTTP login successful—wholesale pricing unlocked.")
                return True
    except Exception as exc:
        logger.warning(f"HTTP login attempt failed ({exc}); falling back to Playwright...")

    return login_with_playwright(base_url, session)


def fetch_active_promotions(session: requests.Session, base_url: str) -> List[Dict[str, Any]]:
    promos: List[Dict[str, Any]] = []
    for promo_url in (f"{base_url}/current-promotions", f"{base_url}/current-promotions.html", base_url):
        try:
            resp = session.get(promo_url, timeout=20)
            if resp.status_code != 200:
                continue
            soup = BeautifulSoup(resp.text, "html.parser")
            text = soup.get_text(" ", strip=True)

            blocks = re.finditer(
                r"(\d{1,2})%\s*off([^.]{0,160}?)(?:promo\s*code|code)\s*[:\-]?\s*([A-Z0-9]{4,15})",
                text,
                re.I,
            )
            for m in blocks:
                pct = int(m.group(1))
                context = m.group(2).strip()
                code = m.group(3).upper()
                if not (5 <= pct <= 50):
                    continue

                min_spend = 0.0
                m_spend = re.search(r"\$(\d[\d,]*)", context)
                if m_spend:
                    min_spend = float(m_spend.group(1).replace(",", ""))

                matched_brands = [b for b in KNOWN_PETEDGE_BRANDS if b.lower() in context.lower()]
                is_clearance_only = "clearance" in context.lower()

                promos.append({
                    "code": code,
                    "pct": pct / 100.0,
                    "min_spend": min_spend,
                    "brands": matched_brands,
                    "clearance_only": is_clearance_only,
                    "summary": f"{pct}% off w/ {code}" + (f" (${int(min_spend)}+)" if min_spend else ""),
                })
        except Exception as exc:
            logger.debug(f"Promo fetch skipped for {promo_url}: {exc}")

    unique: Dict[Tuple[str, float], Dict[str, Any]] = {}
    for p in promos:
        unique[(p["code"], p["pct"])] = p
    result = list(unique.values())
    logger.info(f"Detected {len(result)} active PetEdge promotion rules: {[p['summary'] for p in result]}")
    return result


def best_applicable_promo(
    brand: str,
    is_on_sale: bool,
    promos: List[Dict[str, Any]],
) -> Tuple[float, str]:
    best_rate = 0.0
    best_note = ""
    b_norm = norm_upper(brand)

    for p in promos:
        if p["clearance_only"] and not is_on_sale:
            continue
        if p["brands"]:
            if not any(norm_upper(pb) == b_norm for pb in p["brands"]):
                continue
        if p["pct"] > best_rate:
            best_rate = p["pct"]
            best_note = p["summary"]

    return best_rate, best_note


def is_likely_product_url(url: str, base_host: str) -> bool:
    parsed = urlparse(url)
    if base_host not in parsed.netloc:
        return False
    path = parsed.path.strip("/")
    if not path:
        return False
    first_seg = path.split("/")[0].lower()
    if first_seg in NON_PRODUCT_SLUGS:
        return False
    if path.lower().rstrip(".html") in {c.strip("/").rstrip(".html").lower() for c in CATEGORY_PATHS}:
        return False
    return True


def discover_product_urls(session: requests.Session, base_url: str, max_items: int) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()
    base_host = urlparse(base_url).netloc.replace("www.", "")

    def add_url(u: str, require_html: bool = False) -> bool:
        u_clean = u.split("#")[0].split("?")[0].rstrip("/")
        if require_html and not u_clean.lower().endswith(".html"):
            return False
        if not is_likely_product_url(u_clean, base_host):
            return False
        if u_clean not in seen:
            seen.add(u_clean)
            urls.append(u_clean)
            return True
        return False

    sitemap_candidates = [
        f"{base_url}/sitemap.xml",
        f"{base_url}/pub/sitemap/sitemap.xml",
        f"{base_url}/media/sitemap/sitemap.xml",
    ]
    for sm_url in sitemap_candidates:
        try:
            resp = session.get(sm_url, timeout=25)
            if resp.status_code != 200 or "<loc>" not in resp.text:
                continue
            logger.info(f"Parsing sitemap: {sm_url}")
            root = ET.fromstring(resp.text)
            locs = [el.text.strip() for el in root.iter() if el.tag.endswith("loc") and el.text]
            sub_sitemaps = [u for u in locs if u.endswith(".xml")]
            sub_sitemaps.sort(key=lambda u: 0 if "product" in u.lower() else 1)

            if sub_sitemaps:
                for sub in sub_sitemaps:
                    if len(urls) >= max_items * 2:
                        break
                    try:
                        s_resp = session.get(sub, timeout=25)
                        if s_resp.status_code == 200 and "<loc>" in s_resp.text:
                            s_root = ET.fromstring(s_resp.text)
                            for el in s_root.iter():
                                if el.tag.endswith("loc") and el.text:
                                    add_url(el.text.strip(), require_html=True)
                    except Exception:
                        continue
            else:
                for u in locs:
                    add_url(u, require_html=True)
            if urls:
                logger.info(f"Sitemap yielded {len(urls)} product URLs.")
                break
        except Exception as exc:
            logger.debug(f"Sitemap skipped ({sm_url}): {exc}")

    if len(urls) < max_items:
        logger.info("Crawling paginated PetEdge B2B categories to expand product URL list...")
        for cat_path in CATEGORY_PATHS:
            if len(urls) >= max_items * 2:
                break
            cat_url = urljoin(base_url, cat_path)
            added_in_cat = 0
            for page in range(1, 30):
                if len(urls) >= max_items * 2:
                    break
                paged_url = f"{cat_url}?p={page}" if page > 1 else cat_url
                try:
                    resp = session.get(paged_url, timeout=25)
                    if resp.status_code != 200:
                        break
                    soup = BeautifulSoup(resp.text, "html.parser")
                    links = soup.select("a.product-item-link, .product-item-info a[href], .product-item a[href]")
                    if not links:
                        break
                    new_on_page = 0
                    for a in links:
                        href = a.get("href", "").strip()
                        if href and add_url(urljoin(base_url, href), require_html=False):
                            new_on_page += 1
                            added_in_cat += 1
                    if new_on_page == 0:
                        break
                    time.sleep(0.35)
                except Exception:
                    break
            if added_in_cat > 0:
                logger.info(f"  {cat_url} -> +{added_in_cat} product URLs (total={len(urls)})")

    logger.info(f"Discovered {len(urls)} candidate product URLs. Harvesting up to {max_items} SKUs...")
    return urls[:max_items]


def extract_json_ld_product(soup: BeautifulSoup) -> Dict[str, Any]:
    for script in soup.find_all("script", type="application/ld+json"):
        raw = script.string or script.get_text()
        if not raw:
            continue
        try:
            payload = json.loads(raw)
        except Exception:
            continue
        candidates = payload if isinstance(payload, list) else payload.get("@graph", [payload])
        for node in candidates:
            if isinstance(node, dict) and "product" in str(node.get("@type", "")).lower():
                return node
    return {}


def extract_upc_from_page(soup: BeautifulSoup, ld: Dict[str, Any], raw_html: str) -> str:
    for g_key in ("gtin12", "gtin13", "gtin14", "gtin", "upc", "ean"):
        val = str(ld.get(g_key) or "").strip()
        digits = re.sub(r"\D", "", val)
        if 11 <= len(digits) <= 14 and len(set(digits)) > 1:
            return digits

    for row in soup.select("#product-attribute-specs-table tr, .additional-attributes tr, table.data.table tr"):
        th = row.find("th")
        td = row.find("td")
        if th and td and any(k in th.get_text(" ", strip=True).lower() for k in ("upc", "gtin", "ean", "barcode")):
            digits = re.sub(r"\D", "", td.get_text(strip=True))
            if 11 <= len(digits) <= 14 and len(set(digits)) > 1:
                return digits

    m = re.search(r'"(?:upc|gtin|gtin12|gtin13|gtin14|barcode)"\s*:\s*"(\d{11,14})"', raw_html, re.I)
    if m and len(set(m.group(1))) > 1:
        return m.group(1)

    return ""


def parse_price_selector(soup: BeautifulSoup, selector: str) -> float:
    el = soup.select_one(selector)
    if not el:
        return 0.0
    if el.get("data-price-amount"):
        try:
            return float(str(el["data-price-amount"]).replace(",", ""))
        except ValueError:
            pass
    m = re.search(r"(\d[\d,]*\.\d{2})", el.get_text())
    return float(m.group(1).replace(",", "")) if m else 0.0


def extract_best_tier_price(soup: BeautifulSoup) -> Tuple[float, int]:
    best_price = 0.0
    best_qty = 1
    for li in soup.select(".prices-tier li, ul.tier-prices li"):
        txt = li.get_text(" ", strip=True)
        m_qty = re.search(r"\b(?:buy\s+)?(\d{1,4})\b", txt, re.I)
        m_price = re.search(r"\$(\d[\d,]*\.\d{2})", txt)
        if m_qty and m_price:
            qty = int(m_qty.group(1))
            val = float(m_price.group(1).replace(",", ""))
            if val > 0.05 and (best_price == 0.0 or val < best_price):
                best_price = val
                best_qty = qty
    return best_price, best_qty


def parse_product_page(
    session: requests.Session,
    url: str,
    blocked_brands: Set[str],
    promos: List[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    try:
        resp = session.get(url, timeout=25)
        if resp.status_code != 200:
            return None
    except Exception:
        return None

    raw_html = resp.text
    soup = BeautifulSoup(raw_html, "html.parser")
    ld = extract_json_ld_product(soup)

    title = str(ld.get("name") or "").strip()
    if not title:
        h1 = soup.select_one("h1.page-title span, h1.page-title, h1")
        title = h1.get_text(" ", strip=True) if h1 else ""
    if not title or len(title) < 4:
        return None

    ld_brand = ld.get("brand")
    explicit_brand = ld_brand.get("name", "") if isinstance(ld_brand, dict) else str(ld_brand or "")
    if not explicit_brand:
        for row in soup.select("#product-attribute-specs-table tr, .additional-attributes tr"):
            th = row.find("th")
            td = row.find("td")
            if th and td and "brand" in th.get_text(" ", strip=True).lower():
                explicit_brand = td.get_text(strip=True)
                break

    brand = infer_brand(title, explicit_brand)
    if is_brand_restricted(brand, blocked_brands):
        return None

    mpn = str(ld.get("mpn") or ld.get("sku") or "").strip()
    if not mpn:
        sku_el = soup.select_one('[itemprop="sku"], .product.attribute.sku .value')
        mpn = sku_el.get_text(strip=True) if sku_el else ""
    clean_mpn = clean_alnum(mpn)
    root_mpn = re.sub(r"(?:PK|CS|EA|BX)\d*$", "", clean_mpn) if len(clean_mpn) >= 5 else clean_mpn

    upc_raw = extract_upc_from_page(soup, ld, raw_html)

    final_price = parse_price_selector(soup, '[data-price-type="finalPrice"]')
    if final_price <= 0.05:
        final_price = parse_price_selector(soup, ".product-info-price .price-box .price")
    if final_price <= 0.05:
        offers = ld.get("offers")
        if isinstance(offers, list) and offers:
            offers = offers[0]
        if isinstance(offers, dict):
            try:
                final_price = float(str(offers.get("price") or offers.get("lowPrice") or 0).replace(",", ""))
            except ValueError:
                final_price = 0.0
    if final_price <= 0.05:
        m_json_price = re.search(r'"finalPrice"\s*:\s*\{\s*"amount"\s*:\s*(\d+(?:\.\d+)?)', raw_html)
        if m_json_price:
            final_price = float(m_json_price.group(1))

    if final_price <= 0.05:
        return None

    old_price = parse_price_selector(soup, '[data-price-type="oldPrice"]')
    is_on_sale = old_price > final_price + 0.01
    sale_discount_pct = round(((old_price - final_price) / old_price) * 100, 1) if is_on_sale else 0.0

    pack_qty = parse_pack_qty(title)
    base_unit_cost = round(final_price / pack_qty, 4) if pack_qty > 1 else round(final_price, 4)

    tier_raw_price, tier_qty = extract_best_tier_price(soup)
    tier_unit_cost = round(tier_raw_price / pack_qty, 4) if tier_raw_price > 0.05 else base_unit_cost

    promo_rate, promo_note = best_applicable_promo(brand, is_on_sale, promos)
    code_discounted_unit = round(base_unit_cost * (1.0 - promo_rate), 4) if promo_rate > 0 else base_unit_cost

    best_promo_unit_cost = min(tier_unit_cost, code_discounted_unit)
    gtin14 = upc_raw.zfill(14) if upc_raw else ""

    return {
        "vendor": "PETEDGE",
        "brand": brand,
        "clean_mpn": clean_mpn,
        "root_mpn": root_mpn,
        "gtin14": gtin14,
        "upc_raw": upc_raw,
        "title": title,
        "unit_cost": base_unit_cost,
        "promo_unit_cost": best_promo_unit_cost,
        "raw_cost": round(final_price, 4),
        "regular_price": round(old_price if is_on_sale else final_price, 4),
        "is_on_sale": "YES" if is_on_sale else "NO",
        "sale_discount_pct": sale_discount_pct,
        "tier_min_qty": tier_qty,
        "promo_note": promo_note,
        "uom": "PK" if pack_qty > 1 else "EA",
        "pack_qty": pack_qty,
        "source_url": url,
    }


def register_in_catalog_queue(rows: List[Dict[str, Any]]) -> None:
    if not rows or not Path(DB_PATH).exists():
        return
    try:
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        cols = {r[1] for r in cur.execute("PRAGMA table_info(catalog_ingest_queue)").fetchall()}
        if not cols:
            conn.close()
            return

        inserted = 0
        now_ts = int(time.time())
        for r in rows:
            upc = r["upc_raw"]
            mpn = r["clean_mpn"]
            if not upc and not mpn:
                continue
            exists = cur.execute(
                "SELECT 1 FROM catalog_ingest_queue WHERE vendor = 'PETEDGE' AND (upc = ? OR mpn = ?) LIMIT 1",
                (upc, mpn),
            ).fetchone()
            if exists:
                continue

            row_data: Dict[str, Any] = {
                "vendor": "PETEDGE",
                "brand": r["brand"],
                "title": r["title"],
                "upc": upc,
                "mpn": mpn,
                "wholesale_cost": r["promo_unit_cost"],
                "pack_qty": r["pack_qty"],
                "source_url": r["source_url"],
                "keepa_checked": 0,
                "created_at": now_ts,
            }
            valid_cols = [k for k in row_data if k in cols]
            placeholders = ", ".join(["?"] * len(valid_cols))
            col_list = ", ".join(valid_cols)
            cur.execute(
                f"INSERT OR IGNORE INTO catalog_ingest_queue ({col_list}) VALUES ({placeholders})",
                [row_data[k] for k in valid_cols],
            )
            inserted += cur.rowcount

        conn.commit()
        conn.close()
        logger.info(f"Registered {inserted} new PETEDGE SKUs into catalog_ingest_queue.")
    except Exception as exc:
        logger.warning(f"Skipped catalog_ingest_queue registration: {exc}")


def flush_csv(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)
    shutil.copy2(OUTPUT_CSV, INDEXED_CSV)


def main():
    parser = argparse.ArgumentParser(description="PetEdge Authenticated & Promo-Aware Catalog Scraper (v3.1)")
    parser.add_argument("--max-items", type=int, default=4000, help="Maximum product URLs to harvest")
    parser.add_argument("--delay", type=float, default=0.35, help="Delay in seconds between product page requests")
    parser.add_argument("--run-upc-hunter", action="store_true", help="Chain multipack_reverse_upc_hunter.py after normalizing")
    args = parser.parse_args()

    blocked_brands = load_blocked_brands()
    logger.info(f"Loaded {len(blocked_brands)} restricted brands into PetEdge scraper IP filter.")

    session = requests.Session()
    session.headers.update(HEADERS)

    base_url = resolve_active_base_url(session)
    login_magento_b2b(session, base_url)
    promos = fetch_active_promotions(session, base_url)

    product_urls = discover_product_urls(session, base_url, max_items=args.max_items)
    if not product_urls:
        logger.warning("No PetEdge product URLs discovered; check network or storefront availability.")
        return

    rows: List[Dict[str, Any]] = []
    seen_keys: Set[str] = set()

    try:
        for idx, url in enumerate(product_urls, start=1):
            rec = parse_product_page(session, url, blocked_brands, promos)
            if rec:
                dedup_key = rec["clean_mpn"] or rec["upc_raw"] or rec["title"].lower()
                if dedup_key not in seen_keys:
                    seen_keys.add(dedup_key)
                    rows.append(rec)

            if idx % 25 == 0:
                flush_csv(rows)
            if idx % 50 == 0:
                upc_hits = sum(1 for r in rows if r["upc_raw"])
                logger.info(
                    f"Processed {idx}/{len(product_urls)} pages | Valid open-brand SKUs: {len(rows)} (with UPC: {upc_hits})"
                )
            time.sleep(args.delay + random.uniform(0.05, 0.2))
    finally:
        flush_csv(rows)
        register_in_catalog_queue(rows)

    if not rows:
        logger.warning("0 valid PetEdge SKUs extracted—check PETEDGE_EMAIL/PETEDGE_PASSWORD or page selectors.")
        return

    logger.info(f"Saved {len(rows)} authenticated PetEdge SKUs to {OUTPUT_CSV} & {INDEXED_CSV}")

    norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
    if norm_script.exists():
        subprocess.run(
            [sys.executable, str(norm_script), str(OUTPUT_CSV), str(INDEXED_DIR), "PETEDGE"],
            check=False,
        )

    if args.run_upc_hunter:
        hunter_script = ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"
        if hunter_script.exists():
            subprocess.run(
                [sys.executable, str(hunter_script), "--vendors", "PetEdge"],
                check=False,
            )


if __name__ == "__main__":
    main()
