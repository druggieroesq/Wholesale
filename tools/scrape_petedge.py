#!/usr/bin/env python3
"""
tools/scrape_petedge.py
-----------------------
Authenticates into PetEdge (petedge.com / bosspetedge.com) using Magento 2 customer
credentials from Railway environment variables (PETEDGE_EMAIL, PETEDGE_PASSWORD),
harvests product URLs from XML sitemaps / category pages, extracts logged-in
wholesale pricing, SKUs/MPNs, and UPCs, filters restricted IP brands via
data/ip_blocklist.json, and writes:
  data/catalogs/wholesale_catalogs/incoming/PetEdge_Catalog.csv

Auto-discovered weekly by tools/weekly_catalog_refresh.py and indexed automatically
by tools/auto_cross_catalog_matcher_daemon.py.
"""

import os
import re
import sys
import csv
import json
import time
import logging
import argparse
import unicodedata
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Dict, List, Optional, Set, Any
from urllib.parse import urljoin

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

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_CSV = INCOMING_DIR / "PetEdge_Catalog.csv"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"

BASE_URL = os.getenv("PETEDGE_BASE_URL", "https://www.petedge.com").rstrip("/")
PETEDGE_EMAIL = os.getenv("PETEDGE_EMAIL", "").strip()
PETEDGE_PASSWORD = os.getenv("PETEDGE_PASSWORD", "").strip()

SITEMAP_CANDIDATES = [
    f"{BASE_URL}/sitemap.xml",
    f"{BASE_URL}/pub/sitemap/sitemap.xml",
    f"{BASE_URL}/media/sitemap/sitemap.xml",
]
FALLBACK_CATEGORY_URLS = [
    f"{BASE_URL}/grooming/all-grooming",
    f"{BASE_URL}/grooming-tools",
    f"{BASE_URL}/dog-toys",
    f"{BASE_URL}/dog-treats-chews",
    f"{BASE_URL}/dog-collars-leashes",
    f"{BASE_URL}/cat-supplies",
]

KNOWN_PETEDGE_BRANDS = [
    "Master Equipment",
    "Master Grooming Tools",
    "Top Performance",
    "Zanies",
    "Fresh 'n Clean",
    "Bio-Groom",
    "ProSelect",
    "Ikaria",
    "MetroVac",
    "Artero",
    "Geib",
    "TropiClean",
    "Millers Forge",
    "Petlift",
    "Groomer's Best",
    "Groomers Edge",
    "Davis",
    "Earthbath",
    "Nootie",
    "Warren London",
    "Kenchii",
    "Miracle Care",
    "Resco",
    "Dubl Duck",
]

NON_PRODUCT_SLUGS = {
    "blog", "catalogsearch", "customer", "checkout", "wishlist", "compare",
    "privacy-policy", "terms-and-conditions", "contact", "about-us",
    "petedge-catalogs", "become-a-pet-supplies-retailer", "shipping-policies",
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] PetEdgeScraper: %(message)s"
)
logger = logging.getLogger("PetEdgeScraper")


def norm_upper(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"\s+", " ", s).upper().strip()


def clean_alnum(text: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", norm_upper(text))


def load_blocked_brands() -> Set[str]:
    if not PRIMARY_IP_FILE.exists():
        return set()
    try:
        raw = json.loads(PRIMARY_IP_FILE.read_text(encoding="utf-8"))
        items = raw if isinstance(raw, list) else raw.get("blocked_brands", raw.get("brands", []))
        return {norm_upper(b) for b in items if b}
    except Exception as exc:
        logger.warning(f"Failed loading IP blocklist: {exc}")
        return set()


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
    if explicit_brand and norm_upper(explicit_brand) not in {"PETEDGE", "BOSS PETEDGE", "UNKNOWN", "GENERIC"}:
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


def login_magento_b2b(session: requests.Session) -> bool:
    """Logs into PetEdge's Magento 2 B2B storefront and populates session cookies."""
    if not PETEDGE_EMAIL or not PETEDGE_PASSWORD:
        logger.warning("PETEDGE_EMAIL / PETEDGE_PASSWORD not set in environment; attempting unauthenticated crawl.")
        return False

    login_page_url = f"{BASE_URL}/customer/account/login/"
    logger.info(f"Authenticating PetEdge B2B session as {PETEDGE_EMAIL} at {login_page_url}...")

    try:
        resp = session.get(login_page_url, timeout=25)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")

        form = soup.select_one("form#login-form") or soup.find("form", action=re.compile(r"loginPost", re.I))
        post_url = urljoin(BASE_URL, form["action"]) if (form and form.get("action")) else f"{BASE_URL}/customer/account/loginPost/"

        form_key = ""
        fk_input = (form.find("input", {"name": "form_key"}) if form else None) or soup.find("input", {"name": "form_key"})
        if fk_input and fk_input.get("value"):
            form_key = fk_input["value"].strip()
        if not form_key:
            form_key = session.cookies.get("form_key", "")

        payload = {
            "form_key": form_key,
            "login[username]": PETEDGE_EMAIL,
            "login[password]": PETEDGE_PASSWORD,
            "send": "",
        }
        post_headers = {
            "Referer": login_page_url,
            "Origin": BASE_URL,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        login_resp = session.post(post_url, data=payload, headers=post_headers, timeout=25, allow_redirects=True)

        # Verify session by checking customer account page or logout link
        acct_resp = session.get(f"{BASE_URL}/customer/account/", timeout=25, allow_redirects=True)
        if "/customer/account/login" in acct_resp.url.lower() or "sign out" not in acct_resp.text.lower() and "logout" not in acct_resp.text.lower():
            logger.error("PetEdge login did not establish an active account session—verify PETEDGE_EMAIL, PETEDGE_PASSWORD, and PETEDGE_BASE_URL.")
            return False

        logger.info("PetEdge B2B login successful—wholesale pricing unlocked.")
        return True
    except Exception as exc:
        logger.error(f"PetEdge login request failed: {exc}")
        return False


def discover_product_urls(session: requests.Session, max_items: int) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()

    def add_url(u: str):
        u_clean = u.split("#")[0].split("?")[0].rstrip("/")
        if not u_clean.startswith(BASE_URL):
            return
        path = u_clean[len(BASE_URL):].strip("/")
        if not path or ("/" in path and path.split("/")[0] in NON_PRODUCT_SLUGS):
            return
        if path in NON_PRODUCT_SLUGS:
            return
        if u_clean not in seen:
            seen.add(u_clean)
            urls.append(u_clean)

    for sm_url in SITEMAP_CANDIDATES:
        try:
            resp = session.get(sm_url, timeout=25)
            if resp.status_code != 200 or "<loc>" not in resp.text:
                continue
            logger.info(f"Parsing sitemap: {sm_url}")
            root = ET.fromstring(resp.text)
            locs = [el.text.strip() for el in root.iter() if el.tag.endswith("loc") and el.text]

            sub_sitemaps = [u for u in locs if u.endswith(".xml")]
            if sub_sitemaps:
                for sub in sub_sitemaps:
                    if len(urls) >= max_items * 3:
                        break
                    try:
                        s_resp = session.get(sub, timeout=25)
                        if s_resp.status_code == 200 and "<loc>" in s_resp.text:
                            s_root = ET.fromstring(s_resp.text)
                            for el in s_root.iter():
                                if el.tag.endswith("loc") and el.text:
                                    add_url(el.text.strip())
                    except Exception:
                        continue
            else:
                for u in locs:
                    add_url(u)

            if urls:
                break
        except Exception as exc:
            logger.debug(f"Sitemap check skipped ({sm_url}): {exc}")

    if len(urls) < max_items:
        logger.info("Supplementing product URLs via category pagination...")
        for cat_url in FALLBACK_CATEGORY_URLS:
            if len(urls) >= max_items * 2:
                break
            for page in range(1, 8):
                if len(urls) >= max_items * 2:
                    break
                paged_url = f"{cat_url}?p={page}" if page > 1 else cat_url
                try:
                    resp = session.get(paged_url, timeout=25)
                    if resp.status_code != 200:
                        break
                    soup = BeautifulSoup(resp.text, "html.parser")
                    links = soup.select("a.product-item-link, .product-item-info a[href]")
                    if not links:
                        break
                    for a in links:
                        href = a.get("href", "").strip()
                        if href:
                            add_url(urljoin(BASE_URL, href))
                    time.sleep(0.4)
                except Exception:
                    break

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
            if not isinstance(node, dict):
                continue
            node_type = str(node.get("@type", "")).lower()
            if "product" in node_type:
                return node
    return {}


def parse_product_page(session: requests.Session, url: str, blocked_brands: Set[str]) -> Optional[Dict[str, Any]]:
    try:
        resp = session.get(url, timeout=25)
        if resp.status_code != 200:
            return None
    except Exception:
        return None

    soup = BeautifulSoup(resp.text, "html.parser")
    ld = extract_json_ld_product(soup)

    title = str(ld.get("name") or "").strip()
    if not title:
        h1 = soup.select_one("h1.page-title span, h1.page-title, h1")
        title = h1.get_text(" ", strip=True) if h1 else ""
    if not title or len(title) < 4:
        return None

    ld_brand = ld.get("brand")
    explicit_brand = ld_brand.get("name", "") if isinstance(ld_brand, dict) else str(ld_brand or "")
    brand = infer_brand(title, explicit_brand)
    if is_brand_restricted(brand, blocked_brands):
        return None

    mpn = str(ld.get("mpn") or ld.get("sku") or "").strip()
    if not mpn:
        sku_el = soup.select_one('[itemprop="sku"], .product.attribute.sku .value')
        mpn = sku_el.get_text(strip=True) if sku_el else ""
    clean_mpn = clean_alnum(mpn)
    root_mpn = re.sub(r"(?:PK|CS|EA|BX)\d*$", "", clean_mpn) if len(clean_mpn) >= 5 else clean_mpn

    upc_raw = ""
    for g_key in ("gtin12", "gtin13", "gtin14", "gtin", "upc"):
        val = str(ld.get(g_key) or "").strip()
        digits = re.sub(r"\D", "", val)
        if 8 <= len(digits) <= 14:
            upc_raw = digits
            break

    # Extract logged-in wholesale price (Magento price-wrapper -> data-price-amount -> JSON-LD)
    price = 0.0
    price_wrapper = soup.select_one('[data-price-type="finalPrice"][data-price-amount]')
    if price_wrapper and price_wrapper.get("data-price-amount"):
        try:
            price = float(str(price_wrapper["data-price-amount"]).replace(",", ""))
        except ValueError:
            price = 0.0

    if price <= 0.05:
        price_el = soup.select_one('[data-price-type="finalPrice"] .price, .product-info-price .price-box .price')
        if price_el:
            m_price = re.search(r"(\d[\d,]*\.\d{2})", price_el.get_text())
            if m_price:
                price = float(m_price.group(1).replace(",", ""))

    if price <= 0.05:
        offers = ld.get("offers")
        if isinstance(offers, list) and offers:
            offers = offers[0]
        if isinstance(offers, dict):
            try:
                price = float(str(offers.get("price") or offers.get("lowPrice") or 0).replace(",", ""))
            except ValueError:
                price = 0.0

    if price <= 0.05:
        return None

    pack_qty = parse_pack_qty(title)
    unit_cost = round(price / pack_qty, 4) if pack_qty > 1 else round(price, 4)
    gtin14 = upc_raw.zfill(14) if upc_raw else ""

    return {
        "vendor": "PETEDGE",
        "brand": brand,
        "clean_mpn": clean_mpn,
        "root_mpn": root_mpn,
        "gtin14": gtin14,
        "upc_raw": upc_raw,
        "title": title,
        "unit_cost": unit_cost,
        "raw_cost": round(price, 4),
        "uom": "PK" if pack_qty > 1 else "EA",
        "pack_qty": pack_qty,
        "source_url": url,
    }


def main():
    parser = argparse.ArgumentParser(description="PetEdge Authenticated Wholesale Catalog Scraper")
    parser.add_argument("--max-items", type=int, default=500, help="Maximum product URLs to harvest")
    parser.add_argument("--delay", type=float, default=0.35, help="Delay in seconds between product page requests")
    args = parser.parse_args()

    blocked_brands = load_blocked_brands()
    logger.info(f"Loaded {len(blocked_brands)} restricted brands into PetEdge scraper IP filter.")

    session = requests.Session()
    session.headers.update(HEADERS)
    login_magento_b2b(session)

    product_urls = discover_product_urls(session, max_items=args.max_items)
    if not product_urls:
        logger.warning("No PetEdge product URLs discovered; check network or storefront availability.")
        return

    rows: List[Dict[str, Any]] = []
    seen_keys: Set[str] = set()

    for idx, url in enumerate(product_urls, start=1):
        rec = parse_product_page(session, url, blocked_brands)
        if rec:
            dedup_key = rec["clean_mpn"] or rec["upc_raw"] or rec["title"].lower()
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                rows.append(rec)

        if idx % 50 == 0:
            logger.info(f"Processed {idx}/{len(product_urls)} pages | Valid open-brand SKUs: {len(rows)}")
        time.sleep(args.delay)

    if not rows:
        logger.warning("0 valid PetEdge SKUs extracted—check PETEDGE_EMAIL/PETEDGE_PASSWORD or page selectors.")
        return

    fieldnames = [
        "vendor", "brand", "clean_mpn", "root_mpn", "gtin14", "upc_raw",
        "title", "unit_cost", "raw_cost", "uom", "pack_qty", "source_url"
    ]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    logger.info(f"Saved {len(rows)} authenticated PetEdge SKUs to {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
