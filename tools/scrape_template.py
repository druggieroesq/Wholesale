#!/usr/bin/env python3
"""
tools/scrape_template.py
------------------------
15-Minute Plug-and-Play B2B Distributor Web Scraper Template
- Copy to `tools/scrape_<distributor_slug>.py` (e.g., `tools/scrape_hd_supply.py`).
- `master_orchestrator.py` v7.9.8 automatically discovers and schedules all `tools/scrape_*.py`
  scripts and immediately feeds the output CSV into `catalog_normalizer.py` -> `wholesale_catalogs/indexed/`.
"""

import os
import re
import sys
import time
import logging
from pathlib import Path
from typing import List, Dict
import requests
import pandas as pd
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

# ==============================================================================
# 1. CONFIGURE DISTRIBUTOR SETTINGS (EDIT THESE 6 LINES FOR EACH NEW DISTRIBUTOR)
# ==============================================================================
DISTRIBUTOR_NAME = "NEW_DISTRIBUTOR"
DISTRIBUTOR_SLUG = "new_distributor"
BASE_URL = "https://www.example-distributor.com"
CATEGORY_URLS = [
    f"{BASE_URL}/category/industrial-supplies",
]
ENV_USER_KEY = "NEW_DIST_EMAIL"
ENV_PASS_KEY = "NEW_DIST_PASSWORD"
# ==============================================================================

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [%(levelname)s] Scraper[{DISTRIBUTOR_NAME}]: %(message)s"
)
logger = logging.getLogger(DISTRIBUTOR_SLUG)

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

OUT_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming" / DISTRIBUTOR_NAME
OUT_DIR.mkdir(parents=True, exist_ok=True)


def create_authenticated_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
    })
    email = os.getenv(ENV_USER_KEY, "").strip()
    password = os.getenv(ENV_PASS_KEY, "").strip()
    if email and password:
        try:
            sess.post(f"{BASE_URL}/login", data={"email": email, "password": password}, timeout=20)
        except Exception as e:
            logger.warning(f"Login notice for {DISTRIBUTOR_NAME}: {e}")
    return sess


def parse_product_cards(html: str) -> List[Dict[str, object]]:
    soup = BeautifulSoup(html, "html.parser")
    items: List[Dict[str, object]] = []

    # 2. UPDATE CSS SELECTORS TO MATCH DISTRIBUTOR PRODUCT GRID
    for card in soup.select(".product-card, .product-item"):
        title_el = card.select_one(".product-title, h2, h3")
        mpn_el = card.select_one(".mpn, .sku, [data-mpn]")
        upc_el = card.select_one(".upc, [data-upc]")
        brand_el = card.select_one(".brand, .manufacturer")
        price_el = card.select_one(".price, .your-price")
        link_el = card.select_one("a[href]")

        title = title_el.get_text(" ", strip=True) if title_el else ""
        mpn = mpn_el.get_text(" ", strip=True) if mpn_el else ""
        upc = re.sub(r"\D", "", upc_el.get_text(strip=True)) if upc_el else ""
        brand = brand_el.get_text(" ", strip=True) if brand_el else DISTRIBUTOR_NAME
        raw_price = re.sub(r"[^0-9.]", "", price_el.get_text(strip=True)) if price_el else "0"
        cost = float(raw_price) if raw_price else 0.0

        if cost <= 0.05 or (not mpn and not upc):
            continue

        href = link_el["href"] if link_el else ""
        direct_url = href if href.startswith("http") else (f"{BASE_URL}{href}" if href else "")

        items.append({
            "vendor": DISTRIBUTOR_NAME,
            "brand": brand,
            "mpn": mpn,
            "upc": upc,
            "title": title,
            "unit_cost": round(cost, 2),
            "pack_qty": 1,
            "in_stock": "YES",
            "direct_url": direct_url,
        })
    return items


def run_scrape(max_pages: int = 50) -> Path:
    if DISTRIBUTOR_NAME == "NEW_DISTRIBUTOR":
        logger.info("scrape_template.py is a template; skipping execution until copied to scrape_<vendor>.py.")
        return Path()

    sess = create_authenticated_session()
    all_rows: List[Dict[str, object]] = []

    for base_cat in CATEGORY_URLS:
        for page in range(1, max_pages + 1):
            url = f"{base_cat}?page={page}"
            try:
                resp = sess.get(url, timeout=25)
                if resp.status_code != 200:
                    break
                batch = parse_product_cards(resp.text)
                if not batch:
                    break
                all_rows.extend(batch)
                time.sleep(1.0)
            except Exception as e:
                logger.warning(f"Page {page} error on {url}: {e}")
                break

    out_csv = OUT_DIR / f"{DISTRIBUTOR_SLUG}_catalog.csv"
    if all_rows:
        df = pd.DataFrame(all_rows).drop_duplicates(subset=["mpn", "upc"], keep="first")
        df.to_csv(out_csv, index=False)
        logger.info(f"Saved {len(df)} SKUs for {DISTRIBUTOR_NAME} -> {out_csv}")
    return out_csv


if __name__ == "__main__":
    run_scrape()
