#!/usr/bin/env python3
"""
Contarmarket Authenticated Distributor Scraper (HTML Metafield UPC + Exact Badge & Auto Estimate->Live ContarPlus+)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Crawls reseller-deals, member-deals, deals, volume-discount, price-drop, clearance, best-seller,
  wholesale-products-to-resale, and all-products.
- Extracts UPCs from variant.barcode, tags, body_html, AND /products/<handle> HTML metafields
  (persisted in /app/data/contarmarket_upc_cache.json).
- Parses exact ContarPlus prices ("ContarPlus$27.07", "ContarPlus -5%", "ContarPlus$0.36 back") from product pages
  when not subscribed yet, and switches automatically to 100% live /products/<handle>.js member prices once active.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Tuple
from bs4 import BeautifulSoup
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "")
CONTARMARKET_EMAIL = os.getenv("CONTARMARKET_EMAIL", "")
CONTARMARKET_PASSWORD = os.getenv("CONTARMARKET_PASSWORD", "")
CONTARMARKET_COOKIE = os.getenv("CONTARMARKET_COOKIE", "")
UPC_CACHE_FILE = Path("/app/data/contarmarket_upc_cache.json")

BASE_SITE = "https://www.contarmarket.com"
TARGET_COLLECTIONS = [
    "reseller-deals",
    "member-deals",
    "deals",
    "volume-discount",
    "price-drop",
    "clearance",
    "best-seller",
    "wholesale-products-to-resale",
    "all-products",
]


def build_authenticated_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,*/*;q=0.7",
    })

    if CONTARMARKET_COOKIE:
        sess.headers["Cookie"] = CONTARMARKET_COOKIE
        print("[AUTH] Loaded Contarmarket distributor session from CONTARMARKET_COOKIE.")
        return sess

    if not CONTARMARKET_EMAIL or not CONTARMARKET_PASSWORD:
        print("[WARN] CONTARMARKET_COOKIE / credentials not set — running in public catalog mode.")
        return sess

    try:
        login_page = sess.get(f"{BASE_SITE}/account/login", timeout=20)
        soup = BeautifulSoup(login_page.text, "html.parser")
        form = soup.find("form", {"action": re.compile(r"/account/login")})
        payload: Dict[str, str] = {
            "form_type": "customer_login",
            "utf8": "✓",
            "customer[email]": CONTARMARKET_EMAIL,
            "customer[password]": CONTARMARKET_PASSWORD,
        }
        if form:
            for inp in form.find_all("input", {"type": "hidden"}):
                name = inp.get("name")
                if name and name not in payload:
                    payload[name] = inp.get("value", "")

        resp = sess.post(f"{BASE_SITE}/account/login", data=payload, timeout=25, allow_redirects=True)
        if "/account" in resp.url and "login" not in resp.url:
            print("[AUTH] Successfully logged into Contarmarket distributor portal.")
        else:
            print("[WARN] Shopify login returned challenge/login page. Set CONTARMARKET_COOKIE if CAPTCHA is active.")
    except Exception as exc:
        print(f"[WARN] Contarmarket login error: {exc}")

    return sess


def detect_active_contarplus(sess: requests.Session) -> bool:
    if os.getenv("CONTARPLUS_ACTIVE", "").strip().lower() in ("1", "true", "yes"):
        return True
    try:
        resp = sess.get(f"{BASE_SITE}/account", timeout=15, allow_redirects=True)
        if resp.status_code == 200 and "login" not in resp.url:
            txt = resp.text.lower()
            if any(
                marker in txt
                for marker in (
                    "executive membership active",
                    "contarplus+ active",
                    "active member",
                    "contar credit balance",
                    "membership status: active",
                )
            ):
                return True
    except Exception:
        pass
    return False


def load_upc_cache() -> Dict[str, str]:
    if UPC_CACHE_FILE.exists():
        try:
            data = json.loads(UPC_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return {str(k): str(v) for k, v in data.items()}
        except Exception:
            pass
    return {}


def save_upc_cache(cache: Dict[str, str]) -> None:
    try:
        UPC_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        UPC_CACHE_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save UPC cache: {exc}")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


def extract_inline_upc(variant: Dict[str, Any], tags: List[str], body_html: str) -> str:
    direct = normalize_upc(variant.get("barcode"))
    if direct:
        return direct

    for t in tags:
        m_tag = re.search(r"(?:upc|ean|gtin|barcode)\s*[:#-]?\s*(\d{11,14})", str(t), re.I)
        if m_tag:
            nc = normalize_upc(m_tag.group(1))
            if nc:
                return nc

    plain_body = re.sub(r"<[^>]+>", " ", body_html or "")
    m_body = re.search(r"(?:UPC|EAN|GTIN|Barcode)\s*[:#-]?\s*(\d{11,14})", plain_body, re.I)
    if m_body:
        nc = normalize_upc(m_body.group(1))
        if nc:
            return nc

    return ""


def parse_volume_tier(tags: List[str], body_html: str) -> Tuple[int, float]:
    blob = " ".join(tags) + " " + re.sub(r"<[^>]+>", " ", body_html or "")
    best_qty = 0
    best_disc = 0.0
    for m in re.finditer(r"(\d+)\+\s*(?:packs?|units?)?\s*save\s*(\d+(?:\.\d+)?)%", blob, re.I):
        qty = int(m.group(1))
        disc = float(m.group(2)) / 100.0
        if disc > best_disc:
            best_qty = qty
            best_disc = disc
    return best_qty, best_disc


def parse_contarplus_from_text(blob: str, pack_price: float) -> Tuple[float, str]:
    """Parse exact ContarPlus badges: 'ContarPlus -5%', 'ContarPlus$27.07', or 'ContarPlus$0.36 back'."""
    m_pct = re.search(r"ContarPlus\s*[-−]\s*(\d+(?:\.\d+)?)\s*%", blob, re.I)
    if m_pct:
        pct = float(m_pct.group(1)) / 100.0
        if 0.01 <= pct <= 0.40:
            return pct, f"Badge ContarPlus -{m_pct.group(1)}%"

    m_save = re.search(r"ContarPlus\s*Save\s*\$(\d+(?:\.\d+)?)", blob, re.I)
    if m_save and pack_price > 0:
        amt = float(m_save.group(1))
        pct = min(0.40, amt / pack_price)
        if pct >= 0.01:
            return pct, f"Badge ContarPlus -${amt:.2f}"

    m_back = re.search(r"ContarPlus\s*\$(\d+(?:\.\d+)?)\s*back", blob, re.I)
    if m_back and pack_price > 0:
        credit_amt = float(m_back.group(1))
        pct = min(0.10, credit_amt / pack_price)
        if pct >= 0.005:
            return pct, f"Badge ContarPlus ${credit_amt:.2f} Credit"

    m_price = re.search(r"ContarPlus\s*\$(\d+(?:\.\d+)?)", blob, re.I)
    if m_price and pack_price > 0:
        cp_price = float(m_price.group(1))
        if 0 < cp_price < pack_price:
            pct = min(0.40, (pack_price - cp_price) / pack_price)
            if pct >= 0.01:
                return pct, f"Badge ContarPlus ${cp_price:.2f} (-{pct * 100:.1f}%)"

    return 0.0, ""


def inspect_product_page(
    handle: str, pack_price: float, is_member_active: bool, cookie_header: str
) -> Tuple[str, str, Dict[int, float], float, str]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    }
    if cookie_header:
        headers["Cookie"] = cookie_header

    found_upc = ""
    variant_prices: Dict[int, float] = {}
    badge_disc = 0.0
    badge_label = ""

    try:
        page = requests.get(f"{BASE_SITE}/products/{handle}", headers=headers, timeout=15)
        if page.status_code == 200:
            html = page.text
            for raw_code in re.findall(r"(?:upc|gtin|ean|barcode)[^0-9]{0,30}(\d{11,14})", html, re.I):
                nc = normalize_upc(raw_code)
                if nc:
                    found_upc = nc
                    break
            if not is_member_active:
                plain = re.sub(r"<[^>]+>", " ", html)
                badge_disc, badge_label = parse_contarplus_from_text(plain, pack_price)
    except Exception:
        pass

    if is_member_active:
        try:
            r = requests.get(f"{BASE_SITE}/products/{handle}.js", headers=headers, timeout=15)
            if r.status_code == 200:
                for v in r.json().get("variants") or []:
                    vid = int(v.get("id") or 0)
                    cents = int(v.get("price") or 0)
                    if vid and cents > 0:
                        variant_prices[vid] = round(cents / 100.0, 2)
        except Exception:
            pass

    return handle, found_upc, variant_prices, badge_disc, badge_label


def crawl_collection(sess: requests.Session, collection: str, max_pages: int = 20) -> List[Dict[str, Any]]:
    products: List[Dict[str, Any]] = []
    for page in range(1, max_pages + 1):
        url = f"{BASE_SITE}/collections/{collection}/products.json?limit=250&page={page}"
        try:
            resp = sess.get(url, timeout=25)
            if resp.status_code != 200:
                break
            batch = resp.json().get("products") or []
            if not batch:
                break
            products.extend(batch)
            if len(batch) < 250:
                break
        except Exception as exc:
            print(f"[WARN] Collection {collection} p.{page} failed: {exc}")
            break
        time.sleep(0.3)
    return products


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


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
    parser = argparse.ArgumentParser(description="Contarmarket HTML-Metafield UPC + Estimate->Exact ContarPlus+ scraper")
    parser.add_argument("--est-general-disc", type=float, default=0.06, help="Conservative ContarPlus estimate before subscribing (default 0.06 = 6%%)")
    parser.add_argument("--contarpay-credit", type=float, default=0.02, help="Extra ACH/Zelle credit (default 0.02 = 2%%)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--max-html-fetches", type=int, default=800, help="Max uncached /products/<handle> HTML lookups per run")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    sess = build_authenticated_session()
    is_member_active = detect_active_contarplus(sess)
    mode_banner = "EXACT LIVE CONTARPLUS+ PRICING" if is_member_active else "ESTIMATED CONTARPLUS+ MODE (Pre-Subscription)"
    print(f"[MODE] {mode_banner}")

    upc_cache = load_upc_cache()
    raw_products: Dict[str, Dict[str, Any]] = {}

    for col in TARGET_COLLECTIONS:
        prods = crawl_collection(sess, col)
        print(f"[INFO] Collection '{col}': {len(prods)} products")
        for p in prods:
            handle = str(p.get("handle") or "").strip()
            if not handle:
                continue
            if handle not in raw_products:
                p["_collection"] = col
                raw_products[handle] = p

    handles_to_fetch: List[Tuple[str, float]] = []
    for handle, p in raw_products.items():
        tags = [str(t) for t in (p.get("tags") or [])]
        body_html = p.get("body_html") or ""
        first_price = 0.0
        inline_upc = ""
        for v in p.get("variants") or []:
            if v.get("available", True) and float(v.get("price") or 0) > 0:
                if first_price == 0.0:
                    first_price = float(v.get("price") or 0)
                if not inline_upc:
                    inline_upc = extract_inline_upc(v, tags, body_html)
        if inline_upc:
            upc_cache[handle] = inline_upc

        cached_val = upc_cache.get(handle)
        if is_member_active or cached_val is None:
            if len(handles_to_fetch) < args.max_html_fetches:
                handles_to_fetch.append((handle, first_price))

    print(
        f"[INFO] Unique products: {len(raw_products)} | Cached UPCs: {sum(1 for v in upc_cache.values() if v)} "
        f"| Fetching HTML for {len(handles_to_fetch)} handles..."
    )

    html_meta: Dict[str, Tuple[Dict[int, float], float, str]] = {}
    if handles_to_fetch:
        cookie_hdr = sess.headers.get("Cookie", "")
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = {
                pool.submit(inspect_product_page, h, pr, is_member_active, cookie_hdr): h
                for h, pr in handles_to_fetch
            }
            for fut in as_completed(futures):
                h, found_upc, v_prices, b_disc, b_label = fut.result()
                upc_cache[h] = found_upc
                html_meta[h] = (v_prices, b_disc, b_label)
        save_upc_cache(upc_cache)

    seen_variants: Dict[str, Dict[str, Any]] = {}
    no_upc_count = 0

    for handle, p in raw_products.items():
        upc = upc_cache.get(handle, "")
        if not upc:
            no_upc_count += 1
            continue

        title = str(p.get("title") or "").strip()
        vendor = str(p.get("vendor") or "").strip()
        col = p.get("_collection", "all-products")
        tags = [str(t) for t in (p.get("tags") or [])]
        body_html = p.get("body_html") or ""
        vol_qty, vol_disc = parse_volume_tier(tags, body_html)
        days_to_fba = 12 if any("smart sourcing" in t.lower() for t in tags) else 7

        v_prices, html_disc, html_label = html_meta.get(handle, ({}, 0.0, ""))

        for v in p.get("variants") or []:
            if not v.get("available", True):
                continue
            vid = int(v.get("id") or 0)
            raw_price = float(v.get("price") or 0.0)
            live_member_price = v_prices.get(vid, 0.0)
            if raw_price <= 0 and live_member_price <= 0:
                continue

            if is_member_active or (live_member_price > 0 and raw_price > 0 and live_member_price < raw_price):
                base_pack = live_member_price or raw_price
                member_disc = 0.0
                cp_label = "EXACT CONTARPLUS LIVE"
            else:
                base_pack = live_member_price or raw_price
                if html_disc > 0:
                    member_disc = html_disc
                    cp_label = f"EST. CONTARPLUS ({html_label})"
                elif col in ("member-deals", "reseller-deals"):
                    member_disc = 0.10
                    cp_label = f"EST. CONTARPLUS (-10% {col})"
                else:
                    member_disc = args.est_general_disc
                    cp_label = f"EST. CONTARPLUS (-{int(member_disc * 100)}% Est.)"

            after_member = base_pack * (1.0 - member_disc)
            after_volume = after_member * (1.0 - vol_disc)
            effective_pack = after_volume * (1.0 - args.contarpay_credit)

            pack_qty = extract_pack_count(f"{title} {v.get('title') or ''}")
            single_unit_cost = round((effective_pack / pack_qty) + args.inbound_per_unit, 4)

            if upc in seen_variants and single_unit_cost >= seen_variants[upc]["single_unit_cost"]:
                continue

            seen_variants[upc] = {
                "upc": upc,
                "sku": str(v.get("sku") or "").strip(),
                "title": title,
                "brand": vendor,
                "pack_qty": pack_qty,
                "pack_price": base_pack,
                "cp_label": cp_label,
                "vol_qty": vol_qty,
                "vol_disc_pct": round(vol_disc * 100, 1),
                "single_unit_cost": single_unit_cost,
                "days_to_fba": days_to_fba,
                "collection": col,
            }

    print(
        f"[FUNNEL] Products scanned: {len(raw_products)} | Unique UPCs extracted: {len(seen_variants)} "
        f"| Unbranded/No-UPC items: {no_upc_count}"
    )
    keepa_map = fetch_keepa_by_upcs(list(seen_variants.keys()))
    print(f"[FUNNEL] Keepa ASIN matches: {len(keepa_map)}")

    qualified: List[Dict[str, Any]] = []
    reject_reasons = {"no_keepa_or_low_bb": 0, "negative_margin": 0, "roi_out_of_bounds": 0, "below_500_our_share": 0}

    for upc, item in seen_variants.items():
        kp = keepa_map.get(upc)
        if not kp or kp["buy_box_price"] < 12.0:
            reject_reasons["no_keepa_or_low_bb"] += 1
            continue

        amz_title = kp["title"] or item["title"]
        amz_pack = extract_pack_count(amz_title)
        landed_bundle_cogs = round(item["single_unit_cost"] * amz_pack, 2)
        bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
        if landed_bundle_cogs >= bb:
            reject_reasons["negative_margin"] += 1
            continue

        ref_fee = bb * 0.15
        fba_fee = kp["fba_fee"] if kp["fba_fee"] > 0 else max(3.50, bb * 0.18)
        net_profit = round(bb - ref_fee - fba_fee - landed_bundle_cogs, 2)
        if net_profit <= 0:
            reject_reasons["negative_margin"] += 1
            continue

        roi_pct = (net_profit / landed_bundle_cogs) * 100.0
        if roi_pct < 15.0 or roi_pct > 350.0:
            reject_reasons["roi_out_of_bounds"] += 1
            continue

        vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
        our_share = round(vel / (kp["competitive_fba"] + 1), 1)
        our_monthly_profit = round(our_share * net_profit, 2)
        if our_share < 10.0 or our_monthly_profit < 500.0:
            reject_reasons["below_500_our_share"] += 1
            continue

        tier_note = f" + Vol {item['vol_qty']}+ (-{item['vol_disc_pct']}%)" if item["vol_qty"] > 0 else ""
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
            "days_to_fba": item["days_to_fba"],
            "buy_box_price": bb,
            "avg90_bb": kp["avg90_bb"],
            "wholesale_cost": landed_bundle_cogs,
            "vendor_unit_cost": round(item["single_unit_cost"], 2),
            "vendor": "Contarmarket",
            "notes": (
                f"CONTARMARKET [{item['collection']}] SKU {item['sku']} [{item['cp_label']}{tier_note}] | "
                f"${item['single_unit_cost']:.2f}/u x {amz_pack}-pk = ${landed_bundle_cogs:.2f} COGS | "
                f"{roi_pct:.1f}% ROI | ${our_monthly_profit:,.0f}/mo Our Share"
            ),
        })

    print(f"[FUNNEL] Qualified: {len(qualified)} | Rejections: {reject_reasons}")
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
