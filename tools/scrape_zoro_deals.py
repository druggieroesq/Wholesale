#!/usr/bin/env python3
"""
Zoro Authenticated Account Scraper (Cookie -> Playwright Auto-Login Fallback -> Reseller Deals)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Authentication chain:
  1. ZORO_COOKIE env var (or cached /app/data/zoro_session_cookies.json)
  2. Automatic headless browser login via ZORO_EMAIL + ZORO_PASSWORD (Playwright) when cookie expires
  3. Graceful public + reseller-discount estimation fallback if login challenge blocks headless browser
- Crawls /deals/, Zoro Select, Janitorial, Safety, Plumbing, Electrical, Adhesives, and Packaging.
- Extracts UPC/GTIN/MPN from JSON-LD & HTML specs, caches static metadata in /app/data/zoro_upc_cache.json,
  matches via Keepa API, and enforces the $500/mo Our-Share viability gate before pushing to Code.gs.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional, Tuple
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "")
ZORO_COOKIE = os.getenv("ZORO_COOKIE", "")
ZORO_EMAIL = os.getenv("ZORO_EMAIL", "")
ZORO_PASSWORD = os.getenv("ZORO_PASSWORD", "")

ZORO_CACHE_FILE = Path("/app/data/zoro_upc_cache.json")
ZORO_COOKIE_CACHE_FILE = Path("/app/data/zoro_session_cookies.json")

BASE_SITE = "https://www.zoro.com"
TARGET_PATHS = [
    "/deals/",
    "/c/zoro-select/4510/",
    "/c/janitorial-cleaning-supplies/15/",
    "/c/safety-security/18/",
    "/c/plumbing/17/",
    "/c/electrical-lighting/12/",
    "/c/adhesives-sealants-tape/10/",
    "/c/shipping-packaging-office-supplies/20/",
]


def _verify_session(sess: requests.Session) -> bool:
    try:
        resp = sess.get(f"{BASE_SITE}/account/", timeout=20, allow_redirects=True)
        body_low = resp.text.lower()
        return (
            resp.status_code == 200
            and "login" not in resp.url.lower()
            and any(m in body_low for m in ("sign out", "log out", "order history", "tax exemption", "my account"))
        )
    except Exception:
        return False


def _login_via_playwright(email: str, password: str) -> str:
    """Attempt headless browser login with ZORO_EMAIL & ZORO_PASSWORD and return Cookie header string."""
    try:
        from playwright.sync_api import sync_playwright  # type: ignore
    except ImportError:
        print("[INFO] Playwright not installed in container — skipping headless browser login.")
        return ""

    print("[AUTH] Attempting automated Zoro login via Playwright...")
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            context = browser.new_context(
                user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
            )
            page = context.new_page()
            page.goto(f"{BASE_SITE}/account/login/", wait_until="domcontentloaded", timeout=30000)
            page.wait_for_timeout(1500)

            email_input = page.locator('input[type="email"], input[name*="email" i], input[id*="email" i]').first
            pass_input = page.locator('input[type="password"], input[name*="password" i]').first
            email_input.fill(email)
            pass_input.fill(password)

            submit_btn = page.locator('button[type="submit"], button:has-text("Sign In"), button:has-text("Log In")').first
            submit_btn.click()
            page.wait_for_timeout(4000)

            cookies = context.cookies("https://www.zoro.com")
            browser.close()

            cookie_str = "; ".join(f"{c['name']}={c['value']}" for c in cookies if c.get("name") and c.get("value"))
            if cookie_str:
                ZORO_COOKIE_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
                ZORO_COOKIE_CACHE_FILE.write_text(json.dumps({"cookie": cookie_str, "ts": time.time()}), encoding="utf-8")
            return cookie_str
    except Exception as exc:
        print(f"[WARN] Playwright Zoro login failed: {exc}")
        return ""


def build_authenticated_session() -> Tuple[requests.Session, bool]:
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,*/*;q=0.7",
        "Accept-Language": "en-US,en;q=0.9",
    })

    # 1. Try ZORO_COOKIE from Railway environment
    if ZORO_COOKIE:
        sess.headers["Cookie"] = ZORO_COOKIE
        if _verify_session(sess):
            print("[AUTH] Verified active Zoro session via ZORO_COOKIE.")
            return sess, True
        print("[WARN] ZORO_COOKIE expired or signed out — checking cached/auto-login fallback...")

    # 2. Try cached session cookie saved on persistent volume
    if ZORO_COOKIE_CACHE_FILE.exists():
        try:
            cached = json.loads(ZORO_COOKIE_CACHE_FILE.read_text(encoding="utf-8"))
            c_str = str(cached.get("cookie") or "")
            if c_str:
                sess.headers["Cookie"] = c_str
                if _verify_session(sess):
                    print("[AUTH] Verified active Zoro session from cached volume cookie.")
                    return sess, True
        except Exception:
            pass

    # 3. Auto-login with ZORO_EMAIL & ZORO_PASSWORD
    if ZORO_EMAIL and ZORO_PASSWORD:
        fresh_cookie = _login_via_playwright(ZORO_EMAIL, ZORO_PASSWORD)
        if fresh_cookie:
            sess.headers["Cookie"] = fresh_cookie
            if _verify_session(sess):
                print("[AUTH] Successfully logged into Zoro using ZORO_EMAIL / ZORO_PASSWORD.")
                return sess, True
        print("[WARN] Automated login blocked by bot challenge — update ZORO_COOKIE in Railway for live account pricing.")

    sess.headers.pop("Cookie", None)
    print("[INFO] Running Zoro scraper in unauthenticated fallback mode (applying Reseller Program estimate).")
    return sess, False


def load_cache() -> Dict[str, Dict[str, Any]]:
    if ZORO_CACHE_FILE.exists():
        try:
            data = json.loads(ZORO_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def save_cache(cache: Dict[str, Dict[str, Any]]) -> None:
    try:
        ZORO_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        ZORO_CACHE_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save Zoro UPC cache: {exc}")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


def discover_product_urls(sess: requests.Session, max_pages_per_cat: int = 8) -> List[str]:
    urls: set[str] = set()
    for path in TARGET_PATHS:
        found_in_cat = 0
        for page in range(1, max_pages_per_cat + 1):
            sep = "&" if "?" in path else "?"
            url = f"{BASE_SITE}{path}{sep}page={page}" if page > 1 else f"{BASE_SITE}{path}"
            try:
                resp = sess.get(url, timeout=25)
                if resp.status_code != 200:
                    break
                matches = re.findall(r'href="(/[\w-]+/i/[A-Za-z0-9]+/)"', resp.text)
                if not matches:
                    break
                before = len(urls)
                for m in matches:
                    urls.add(BASE_SITE + m)
                added = len(urls) - before
                found_in_cat += added
                if added == 0:
                    break
            except Exception as exc:
                print(f"[WARN] Zoro category {path} p.{page} failed: {exc}")
                break
            time.sleep(0.4)
        print(f"[INFO] Zoro path '{path}': discovered {found_in_cat} product URLs")
    return sorted(urls)


def parse_zoro_product_page(url: str, cookie_header: str) -> Optional[Dict[str, Any]]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    }
    if cookie_header:
        headers["Cookie"] = cookie_header

    try:
        resp = requests.get(url, headers=headers, timeout=20)
        if resp.status_code != 200:
            return None
        html = resp.text

        ld_blocks = re.findall(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', html, re.S | re.I)
        title = ""
        brand = ""
        sku = ""
        mpn = ""
        upc = ""
        price = 0.0
        in_stock = True
        is_zoro_select = "zoro select" in html.lower()

        for raw_ld in ld_blocks:
            try:
                obj = json.loads(raw_ld.strip())
                items = obj if isinstance(obj, list) else [obj]
                for it in items:
                    if str(it.get("@type") or "").lower() == "product":
                        title = str(it.get("name") or title).strip()
                        b = it.get("brand")
                        if isinstance(b, dict):
                            brand = str(b.get("name") or brand).strip()
                        elif isinstance(b, str):
                            brand = b.strip()
                        sku = str(it.get("sku") or sku).strip()
                        mpn = str(it.get("mpn") or mpn).strip()
                        for g_key in ("gtin12", "gtin13", "gtin14", "gtin", "upc"):
                            if it.get(g_key):
                                upc = normalize_upc(it.get(g_key))
                                if upc:
                                    break
                        offers = it.get("offers")
                        if isinstance(offers, list) and offers:
                            offers = offers[0]
                        if isinstance(offers, dict):
                            p_val = float(offers.get("price") or 0)
                            if p_val > 0:
                                price = p_val
                            avail = str(offers.get("availability") or "")
                            if "outofstock" in avail.lower():
                                in_stock = False
            except Exception:
                continue

        m_dom_price = re.search(r'data-za="product-price"[^>]*>\s*\$?\s*(\d+(?:,\d{3})*(?:\.\d{2})?)', html, re.I)
        if m_dom_price:
            dom_val = float(m_dom_price.group(1).replace(",", ""))
            if 0 < dom_val < price or price == 0.0:
                price = dom_val

        if not upc:
            for raw_code in re.findall(r"(?:upc|gtin|ean)[^0-9]{0,25}(\d{11,14})", html, re.I):
                nc = normalize_upc(raw_code)
                if nc:
                    upc = nc
                    break

        if not upc or price <= 0 or not in_stock:
            return None

        return {
            "url": url,
            "upc": upc,
            "sku": sku,
            "mpn": mpn,
            "title": title,
            "brand": brand,
            "price": price,
            "is_zoro_select": is_zoro_select,
        }
    except Exception:
        return None


def fetch_keepa_by_upcs(upcs: List[str]) -> Dict[str, Dict[str, Any]]:
    if not KEEPA_API_KEY or not upcs:
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(upcs), 50):
        batch = upcs[i : i + 50]
        params = {"key": KEEPA_API_KEY, "domain": 1, "code": ",".join(batch), "stats": 90, "buybox": 1}
        try:
            resp = requests.get("https://api.keepa.com/product", params=params, timeout=30)
            resp.raise_for_status()
            for prod in resp.json().get("products") or []:
                asin = str(prod.get("asin") or "").strip().upper()
                if not asin:
                    continue
                stats = prod.get("stats") or {}
                current = stats.get("current") or []
                avg90 = stats.get("avg90") or []
                bb_cents = (
                    current[18]
                    if len(current) > 18 and current[18] and current[18] > 0
                    else (current[1] if len(current) > 1 and current[1] and current[1] > 0 else 0)
                )
                avg90_cents = avg90[18] if len(avg90) > 18 and avg90[18] and avg90[18] > 0 else bb_cents
                bsr = current[3] if len(current) > 3 and current[3] and current[3] > 0 else 0
                fba = max(0, int(stats.get("offerCountFBA") or 0))
                fbm = max(0, int(stats.get("offerCountFBM") or 0))
                rec = {
                    "asin": asin,
                    "title": prod.get("title") or "",
                    "brand": prod.get("brand") or "",
                    "category": (prod.get("categoryTree") or [{}])[0].get("name", ""),
                    "buy_box_price": round(bb_cents / 100.0, 2),
                    "avg90_bb": round(avg90_cents / 100.0, 2),
                    "sales_rank": int(bsr),
                    "competitive_fba": fba,
                    "fbm_sellers": fbm,
                    "total_sellers": fba + fbm,
                    "monthly_velocity": int(prod.get("monthlySold") or 0),
                    "drops_90": int(stats.get("salesRankDrops90") or 0),
                    "fba_fee": round(((prod.get("fbaFees") or {}).get("pickAndPackFee") or 0) / 100.0, 2),
                }
                for field in ("upcList", "eanList"):
                    for c in prod.get(field) or []:
                        nc = normalize_upc(c)
                        if nc:
                            out[nc] = rec
        except Exception as exc:
            print(f"[WARN] Keepa lookup failed: {exc}")
        time.sleep(0.5)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Zoro Authenticated Account & Weekly Deals Scraper")
    parser.add_argument(
        "--fallback-reseller-discount",
        type=float,
        default=0.10,
        help="Reseller discount estimate ONLY when unauthenticated (default 0.10 = 10%% on Zoro Select)",
    )
    parser.add_argument("--ach-discount", type=float, default=0.01, help="Net 30 ACH payment discount (default 0.01 = 1%%)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--max-fetches", type=int, default=800, help="Max product pages to fetch per run")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    sess, is_logged_in = build_authenticated_session()
    cache = load_cache()
    urls = discover_product_urls(sess)
    print(f"[INFO] Total unique Zoro product URLs discovered: {len(urls)}")

    to_fetch = urls[: args.max_fetches]
    cookie_hdr = sess.headers.get("Cookie", "")
    parsed_items: Dict[str, Dict[str, Any]] = {}

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(parse_zoro_product_page, u, cookie_hdr): u for u in to_fetch}
        for fut in as_completed(futures):
            u = futures[fut]
            res = fut.result()
            if not res:
                continue
            cache[u] = res
            upc = res["upc"]

            if is_logged_in:
                disc = 0.0
                price_mode = "LIVE ACCOUNT PRICE"
            else:
                disc = args.fallback_reseller_discount if res["is_zoro_select"] else args.fallback_reseller_discount * 0.5
                price_mode = f"EST. -{int(disc * 100)}%"

            net_pack = res["price"] * (1.0 - disc) * (1.0 - args.ach_discount)
            pack_qty = extract_pack_count(res["title"])
            unit_cost = round((net_pack / pack_qty) + args.inbound_per_unit, 4)

            if upc in parsed_items and unit_cost >= parsed_items[upc]["single_unit_cost"]:
                continue

            parsed_items[upc] = {
                "upc": upc,
                "sku": res["sku"],
                "mpn": res["mpn"],
                "title": res["title"],
                "brand": res["brand"],
                "pack_qty": pack_qty,
                "single_unit_cost": unit_cost,
                "price_mode": price_mode,
            }

    save_cache(cache)
    print(f"[FUNNEL] Zoro valid UPCs extracted: {len(parsed_items)}. Querying Keepa...")
    keepa_map = fetch_keepa_by_upcs(list(parsed_items.keys()))
    print(f"[FUNNEL] Keepa ASIN matches: {len(keepa_map)}")

    qualified: List[Dict[str, Any]] = []
    for upc, item in parsed_items.items():
        kp = keepa_map.get(upc)
        if not kp or kp["buy_box_price"] < 12.0:
            continue

        amz_title = kp["title"] or item["title"]
        amz_pack = extract_pack_count(amz_title)
        landed_bundle_cogs = round(item["single_unit_cost"] * amz_pack, 2)
        bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
        if landed_bundle_cogs >= bb:
            continue

        ref_fee = bb * 0.15
        fba_fee = kp["fba_fee"] if kp["fba_fee"] > 0 else max(3.50, bb * 0.18)
        net_profit = round(bb - ref_fee - fba_fee - landed_bundle_cogs, 2)
        if net_profit <= 0:
            continue

        roi_pct = (net_profit / landed_bundle_cogs) * 100.0
        if roi_pct < 15.0 or roi_pct > 350.0:
            continue

        vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
        our_share = round(vel / (kp["competitive_fba"] + 1), 1)
        our_monthly_profit = round(our_share * net_profit, 2)
        if our_share < 10.0 or our_monthly_profit < 500.0:
            continue

        qualified.append({
            "asin": kp["asin"],
            "title": amz_title,
            "brand": kp["brand"] or item["brand"],
            "category": kp["category"],
            "pack_count": amz_pack,
            "monthly_velocity": vel,
            "competitive_fba": kp["competitive_fba"],
            "fbm_sellers": kp["fbm_sellers"],
            "total_sellers": kp["total_sellers"],
            "sales_rank": kp["sales_rank"],
            "days_to_fba": 6,
            "buy_box_price": bb,
            "avg90_bb": kp["avg90_bb"],
            "wholesale_cost": landed_bundle_cogs,
            "vendor_unit_cost": round(item["single_unit_cost"], 2),
            "vendor": "Zoro",
            "notes": (
                f"ZORO SKU {item['sku']} (MPN {item['mpn']} | {item['price_mode']} + 1% ACH) | "
                f"${item['single_unit_cost']:.2f}/u x {amz_pack}-pk = ${landed_bundle_cogs:.2f} COGS | "
                f"{roi_pct:.1f}% ROI | ${our_monthly_profit:,.0f}/mo Our Share"
            ),
        })

    print(f"[FUNNEL] Qualified Zoro leads: {len(qualified)}")
    if args.dry_run or not qualified:
        return

    for i in range(0, len(qualified), 100):
        chunk = qualified[i : i + 100]
        is_last = (i + 100) >= len(qualified)
        resp = requests.post(
            WEBHOOK_URL,
            json={"action": "APPEND_LEADS", "leads": chunk, "skip_sync": not is_last},
            timeout=60,
        )
        print(f"[POST] Batch {i // 100 + 1}: {resp.text[:200]}")


if __name__ == "__main__":
    main()
