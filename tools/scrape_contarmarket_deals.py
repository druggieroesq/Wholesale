#!/usr/bin/env python3
"""
Contarmarket Authenticated Distributor Scraper (Auto-Switching Estimate -> Exact ContarPlus+ Mode)
- Auto-discovered every 7 days by tools/weekly_catalog_refresh.py (scrape_*.py).
- Detects whether CONTARMARKET_COOKIE has an active ContarPlus+ membership:
  * If ACTIVE: Uses 100% exact live member prices from /products/<handle>.js (zero estimation).
  * If NOT YET ACTIVE: Uses exact product-page ContarPlus badges when exposed, 10% on member-deals,
    and a conservative 5% estimate on other promo collections (tagged [EST. CONTARPLUS] in notes).
- Catches rotating specials (member-deals, deals, price-drop, clearance, volume-discount) every week.
"""

import argparse
import os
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

BASE_SITE = "https://www.contarmarket.com"
TARGET_COLLECTIONS = [
    "member-deals",
    "deals",
    "volume-discount",
    "price-drop",
    "clearance",
    "wholesale-products-to-resale",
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
    """Auto-detect if the logged-in account already has an active ContarPlus+ membership."""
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


def parse_contarplus_from_tags(tags: List[str], body_html: str, pack_price: float) -> Tuple[float, str]:
    blob = " ".join(tags) + " " + re.sub(r"<[^>]+>", " ", body_html or "")
    m_pct = re.search(r"contar\s*plus[^\d]{0,12}[-−]?\s*(\d+(?:\.\d+)?)\s*%", blob, re.I)
    if m_pct:
        pct = float(m_pct.group(1)) / 100.0
        if 0.01 <= pct <= 0.40:
            return pct, f"Badge ContarPlus -{m_pct.group(1)}%"

    m_dollar = re.search(r"contar\s*plus[^\d$]{0,12}save\s*\$(\d+(?:\.\d+)?)", blob, re.I)
    if m_dollar and pack_price > 0:
        save_amt = float(m_dollar.group(1))
        pct = min(0.40, save_amt / pack_price)
        if pct >= 0.01:
            return pct, f"Badge ContarPlus -${save_amt:.2f}"

    return 0.0, ""


def fetch_product_member_pricing(
    sess: requests.Session, handle: str, pack_price: float, is_member_active: bool
) -> Tuple[Dict[int, float], float, str]:
    """Fetch /products/<handle>.js (exact price) and product HTML badge when in estimate mode."""
    variant_prices: Dict[int, float] = {}
    badge_disc = 0.0
    badge_label = ""

    try:
        r = sess.get(f"{BASE_SITE}/products/{handle}.js", timeout=15)
        if r.status_code == 200:
            data = r.json()
            for v in data.get("variants") or []:
                vid = int(v.get("id") or 0)
                cents = int(v.get("price") or 0)
                if vid and cents > 0:
                    variant_prices[vid] = round(cents / 100.0, 2)
    except Exception:
        pass

    if not is_member_active:
        try:
            page = sess.get(f"{BASE_SITE}/products/{handle}", timeout=15)
            if page.status_code == 200:
                text = re.sub(r"<[^>]+>", " ", page.text)
                m_pct = re.search(r"ContarPlus\s*[-−]\s*(\d+(?:\.\d+)?)\s*%", text, re.I)
                if m_pct:
                    pct = float(m_pct.group(1)) / 100.0
                    if 0.01 <= pct <= 0.40:
                        badge_disc = pct
                        badge_label = f"Badge ContarPlus -{m_pct.group(1)}%"
                else:
                    m_save = re.search(r"ContarPlus\s*Save\s*\$(\d+(?:\.\d+)?)", text, re.I)
                    if m_save and pack_price > 0:
                        amt = float(m_save.group(1))
                        pct = min(0.40, amt / pack_price)
                        if pct >= 0.01:
                            badge_disc = pct
                            badge_label = f"Badge ContarPlus -${amt:.2f}"
        except Exception:
            pass

    return variant_prices, badge_disc, badge_label


def crawl_collection(sess: requests.Session, collection: str, max_pages: int = 15) -> List[Dict[str, Any]]:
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
        time.sleep(0.35)
    return products


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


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
    parser = argparse.ArgumentParser(description="Contarmarket auto-switching Estimate -> Exact ContarPlus+ scraper")
    parser.add_argument(
        "--est-member-deals-disc",
        type=float,
        default=0.10,
        help="Estimated ContarPlus discount on member-deals when not yet subscribed (default 0.10 = 10%%)",
    )
    parser.add_argument(
        "--est-general-disc",
        type=float,
        default=0.05,
        help="Conservative estimated ContarPlus discount on other promo collections before subscribing (default 0.05 = 5%%)",
    )
    parser.add_argument("--contarpay-credit", type=float, default=0.02, help="Extra ACH/Zelle credit (default 0.02 = 2%%)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    sess = build_authenticated_session()
    is_member_active = detect_active_contarplus(sess)
    mode_banner = "EXACT LIVE CONTARPLUS+ PRICING" if is_member_active else "ESTIMATED CONTARPLUS+ MODE (Pre-Subscription)"
    print(f"[MODE] {mode_banner}")

    seen_variants: Dict[str, Dict[str, Any]] = {}

    for col in TARGET_COLLECTIONS:
        prods = crawl_collection(sess, col)
        print(f"[INFO] Collection '{col}': {len(prods)} products")
        for p in prods:
            title = str(p.get("title") or "").strip()
            handle = str(p.get("handle") or "").strip()
            vendor = str(p.get("vendor") or "").strip()
            tags = [str(t) for t in (p.get("tags") or [])]
            vol_qty, vol_disc = parse_volume_tier(tags, p.get("body_html") or "")
            days_to_fba = 12 if any("smart sourcing" in t.lower() for t in tags) else 7

            first_price = 0.0
            for v0 in p.get("variants") or []:
                if v0.get("available", True) and float(v0.get("price") or 0) > 0:
                    first_price = float(v0.get("price") or 0)
                    break

            tag_disc, tag_label = parse_contarplus_from_tags(tags, p.get("body_html") or "", first_price)
            member_prices: Dict[int, float] = {}
            html_disc = 0.0
            html_label = ""
            if handle:
                member_prices, html_disc, html_label = fetch_product_member_pricing(
                    sess, handle, first_price, is_member_active
                )

            for v in p.get("variants") or []:
                if not v.get("available", True):
                    continue
                upc = normalize_upc(v.get("barcode"))
                if not upc:
                    continue

                vid = int(v.get("id") or 0)
                raw_price = float(v.get("price") or 0.0)
                live_member_price = member_prices.get(vid, 0.0)
                if raw_price <= 0 and live_member_price <= 0:
                    continue

                # Auto-switch between Exact Live Member Price vs Pre-Subscription Estimate
                if is_member_active or (live_member_price > 0 and raw_price > 0 and live_member_price < raw_price):
                    base_pack = live_member_price or raw_price
                    member_disc = 0.0
                    cp_label = "EXACT CONTARPLUS LIVE"
                else:
                    base_pack = live_member_price or raw_price
                    if html_disc > 0:
                        member_disc = html_disc
                        cp_label = f"EST. CONTARPLUS ({html_label})"
                    elif tag_disc > 0:
                        member_disc = tag_disc
                        cp_label = f"EST. CONTARPLUS ({tag_label})"
                    elif col == "member-deals":
                        member_disc = args.est_member_deals_disc
                        cp_label = f"EST. CONTARPLUS (-{int(member_disc * 100)}% Member-Deals)"
                    else:
                        member_disc = args.est_general_disc
                        cp_label = f"EST. CONTARPLUS (-{int(member_disc * 100)}% Est.)"

                # Sequential Contarmarket math: Member Discount -> Volume Discount -> ContarPay Credit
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

    print(f"[INFO] Unique in-stock Contarmarket UPCs: {len(seen_variants)}. Querying Keepa...")
    keepa_map = fetch_keepa_by_upcs(list(seen_variants.keys()))
    print(f"[INFO] Matched {len(keepa_map)} UPCs to Amazon ASINs.")

    qualified: List[Dict[str, Any]] = []
    for upc, item in seen_variants.items():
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

    print(f"[INFO] {len(qualified)} qualified Contarmarket deals ready ({mode_banner}).")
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
