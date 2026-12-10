#!/usr/bin/env python3
"""
Zoro Authenticated Account Scraper (ZORO_PROXY + Cookie Parser + 2-Step Playwright Auto-Login)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Supports optional ZORO_PROXY (http://user:pass@host:port) for residential IP routing on Railway.
- Authenticates via ZORO_COOKIE (Base64 JSON, raw Cookie-Editor JSON, or 'k=v' header string)
  or falls back to Zoro's 2-step login (Email -> Continue -> Password -> Sign In) using
  ZORO_EMAIL and ZORO_PASSWORD.
- Crawls /deals/, Zoro Select, Janitorial, Safety, Plumbing, Electrical, Adhesives, and Packaging.
- Extracts UPC/GTIN/MPN from JSON-LD & HTML specs, caches metadata in /app/data/zoro_upc_cache.json,
  matches via Keepa API, and enforces the $500/mo Our-Share viability gate before pushing to Code.gs.
"""

import argparse
import base64
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
ZORO_COOKIE = os.getenv("ZORO_COOKIE", "").strip()
ZORO_EMAIL = os.getenv("ZORO_EMAIL", "").strip()
ZORO_PASSWORD = os.getenv("ZORO_PASSWORD", "").strip()
ZORO_PROXY = os.getenv("ZORO_PROXY", "").strip()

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


def parse_cookie_input(raw: str) -> List[Dict[str, Any]]:
    """Convert Base64 JSON, raw Cookie-Editor JSON array, or 'k=v; k2=v2' header string into Playwright cookies."""
    raw = (raw or "").strip()
    if not raw:
        return []

    if not raw.startswith("[") and "=" not in raw[:40]:
        try:
            raw = base64.b64decode(raw).decode("utf-8").strip()
        except Exception as exc:
            print(f"[WARN] Could not Base64-decode ZORO_COOKIE: {exc}")

    if raw.startswith("["):
        try:
            arr = json.loads(raw)
            if isinstance(arr, dict):
                arr = [arr]
            pw_cookies = []
            for item in arr:
                name = str(item.get("name") or "").strip()
                val = str(item.get("value") or "").strip()
                if not name:
                    continue
                c: Dict[str, Any] = {
                    "name": name,
                    "value": val,
                    "domain": str(item.get("domain") or ".zoro.com"),
                    "path": str(item.get("path") or "/"),
                    "secure": bool(item.get("secure", True)),
                    "httpOnly": bool(item.get("httpOnly", False)),
                }
                ss = str(item.get("sameSite") or "").capitalize()
                if ss in ("Strict", "Lax", "None"):
                    c["sameSite"] = ss
                pw_cookies.append(c)
            return pw_cookies
        except Exception as exc:
            print(f"[WARN] Could not parse ZORO_COOKIE JSON: {exc}")

    if raw.lower().startswith("cookie:"):
        raw = raw.split(":", 1)[1].strip()

    pw_cookies = []
    for part in raw.split(";"):
        if "=" in part:
            k, v = part.strip().split("=", 1)
            if k.strip():
                pw_cookies.append({
                    "name": k.strip(),
                    "value": v.strip(),
                    "domain": ".zoro.com",
                    "path": "/",
                    "secure": True,
                })
    return pw_cookies


def build_playwright_proxy(proxy_url: str) -> Optional[Dict[str, str]]:
    if not proxy_url:
        return None
    pr = urlparse(proxy_url)
    if not pr.hostname or not pr.port:
        print("[WARN] ZORO_PROXY format invalid (expected http://user:pass@host:port) — ignoring proxy.")
        return None
    cfg: Dict[str, str] = {"server": f"{pr.scheme or 'http'}://{pr.hostname}:{pr.port}"}
    if pr.username:
        cfg["username"] = pr.username
    if pr.password:
        cfg["password"] = pr.password
    return cfg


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


def _is_page_logged_in(page: Any) -> bool:
    try:
        page.goto(f"{BASE_SITE}/account/", wait_until="domcontentloaded", timeout=25000)
        page.wait_for_timeout(2000)
        html_low = page.content().lower()
        return "login" not in page.url.lower() and any(
            m in html_low for m in ("sign out", "log out", "order history", "tax exemption", "my account")
        )
    except Exception:
        return False


def _perform_two_step_login(page: Any, email: str, password: str) -> bool:
    """Handle Zoro's 2-step login: Step 1 Email -> Continue -> Step 2 Password -> Sign In."""
    try:
        print("[AUTH] Attempting 2-step Zoro login via Playwright...")
        page.goto(f"{BASE_SITE}/account/login/", wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(2000)

        email_input = page.locator('input[type="email"], input[name*="email" i], input[id*="email" i]').first
        email_input.wait_for(state="visible", timeout=15000)
        email_input.fill(email)

        pass_input = page.locator('input[type="password"], input[name*="password" i]').first
        if not pass_input.is_visible():
            cont_btn = page.locator(
                'button[type="submit"], button:has-text("Continue"), button:has-text("Next"), button:has-text("Sign In")'
            ).first
            cont_btn.click()
            page.wait_for_timeout(2500)

        pass_input.wait_for(state="visible", timeout=15000)
        pass_input.fill(password)

        submit_btn = page.locator('button[type="submit"], button:has-text("Sign In"), button:has-text("Log In")').first
        submit_btn.click()
        page.wait_for_timeout(4500)
        return _is_page_logged_in(page)
    except Exception as exc:
        print(f"[WARN] 2-step Playwright login failed: {exc}")
        return False


def parse_product_html(url: str, html: str) -> Optional[Dict[str, Any]]:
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


def crawl_zoro_with_playwright(max_pages_per_cat: int, max_fetches: int) -> Tuple[List[Dict[str, Any]], bool]:
    from playwright.sync_api import sync_playwright  # type: ignore

    raw_cookie = ZORO_COOKIE
    if not raw_cookie and ZORO_COOKIE_CACHE_FILE.exists():
        try:
            raw_cookie = str(json.loads(ZORO_COOKIE_CACHE_FILE.read_text(encoding="utf-8")).get("cookie") or "")
        except Exception:
            pass

    pw_cookies = parse_cookie_input(raw_cookie)
    print(f"[AUTH] Parsed {len(pw_cookies)} cookies from ZORO_COOKIE / cache.")

    launch_kwargs: Dict[str, Any] = {
        "headless": True,
        "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"],
    }
    proxy_cfg = build_playwright_proxy(ZORO_PROXY)
    if proxy_cfg:
        launch_kwargs["proxy"] = proxy_cfg
        print(f"[NET] Routing Zoro Playwright through proxy: {proxy_cfg['server']}")

    urls: set[str] = set()
    results: List[Dict[str, Any]] = []
    logged_in = False

    with sync_playwright() as p:
        browser = p.chromium.launch(**launch_kwargs)
        context = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            viewport={"width": 1440, "height": 900},
        )
        context.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
        if pw_cookies:
            context.add_cookies(pw_cookies)

        page = context.new_page()

        # Verify existing cookies first, then fall back to 2-step email/password login
        if pw_cookies and _is_page_logged_in(page):
            logged_in = True
            print("[AUTH] Verified active logged-in Zoro account via cookies!")
        elif ZORO_EMAIL and ZORO_PASSWORD:
            logged_in = _perform_two_step_login(page, ZORO_EMAIL, ZORO_PASSWORD)
            if logged_in:
                print("[AUTH] Successfully logged in via 2-step email/password!")

        # Discover product URLs
        for path in TARGET_PATHS:
            found_in_cat = 0
            for pg in range(1, max_pages_per_cat + 1):
                sep = "&" if "?" in path else "?"
                target = f"{BASE_SITE}{path}{sep}page={pg}" if pg > 1 else f"{BASE_SITE}{path}"
                try:
                    resp = page.goto(target, wait_until="domcontentloaded", timeout=25000)
                    page.wait_for_timeout(2000)
                    status = resp.status if resp else 0
                    html = page.content()
                    if status == 403 or "access denied" in html.lower():
                        print(f"[WARN] WAF 403 on {path} p.{pg}")
                        break
                    matches = re.findall(r'href="(/[\w-]+/i/[A-Za-z0-9]+/)"', html)
                    before = len(urls)
                    for m in matches:
                        urls.add(BASE_SITE + m)
                    added = len(urls) - before
                    found_in_cat += added
                    if added == 0:
                        break
                except Exception as exc:
                    print(f"[WARN] Category error on {path} p.{pg}: {exc}")
                    break
            print(f"[INFO] Zoro path '{path}': discovered {found_in_cat} product URLs")

        sorted_urls = sorted(urls)[:max_fetches]
        print(f"[INFO] Fetching {len(sorted_urls)} Zoro product pages via Chromium...")

        for idx, u in enumerate(sorted_urls, 1):
            try:
                page.goto(u, wait_until="domcontentloaded", timeout=20000)
                page.wait_for_timeout(900)
                parsed = parse_product_html(u, page.content())
                if parsed:
                    results.append(parsed)
                if idx % 50 == 0:
                    print(f"[INFO] Scraped {idx}/{len(sorted_urls)} pages | Valid UPCs so far: {len(results)}")
            except Exception:
                continue

        # Save refreshed session cookies to persistent volume
        try:
            fresh = context.cookies("https://www.zoro.com")
            if fresh:
                ZORO_COOKIE_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
                ZORO_COOKIE_CACHE_FILE.write_text(
                    json.dumps({"cookie": json.dumps(fresh), "ts": time.time()}), encoding="utf-8"
                )
        except Exception:
            pass

        browser.close()

    return results, logged_in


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
    parser.add_argument("--ach-discount", type=float, default=0.0, help="Net 30 ACH payment discount (default 0.0)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--max-pages", type=int, default=4, help="Max category pages to crawl per category")
    parser.add_argument("--max-fetches", type=int, default=350, help="Max product pages to inspect per run")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    cache = load_cache()
    raw_items, is_logged_in = crawl_zoro_with_playwright(args.max_pages, args.max_fetches)
    parsed_items: Dict[str, Dict[str, Any]] = {}

    for res in raw_items:
        cache[res["url"]] = res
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
                f"ZORO SKU {item['sku']} (MPN {item['mpn']} | {item['price_mode']}) | "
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
