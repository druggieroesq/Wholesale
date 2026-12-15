python3 - << 'PY'
from pathlib import Path

code = '''#!/usr/bin/env python3
"""
tools/scrape_msc_direct.py (v3.2 — HTTP/1.1 Akamai Bypass + Live Search-Box XHR + Keepa MRO Discovery)
------------------------------------------------------------------------------------------------------
- Launches Chromium with `--disable-http2` and `--disable-blink-features=AutomationControlled`.
- Types search queries directly into MSC Direct's live search bar to trigger XHR product JSON,
  with fallback to `/browse/tn/?searchterm=...` (`wait_until="domcontentloaded"`), SSR JSON,
  and rendered DOM cards.
- Never stalls on `networkidle` timeouts.
- When cloud-IP Akamai blocks the storefront (0 portal SKUs), automatically falls back to Keepa
  Reverse-MRO discovery across MSC industrial brands, storing catalog-priced matches as `ACTIVE`
  and unverified-cost discoveries strictly as `MANUAL_REVIEW` (`>= 60 u/mo`, `>= $3.00/u`, `>= $500/mo` pool).
"""

import argparse
import fcntl
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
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

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MSCDirectScraper: %(message)s",
)
logger = logging.getLogger("MSCDirectScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.mscdirect.com"
DIST_USER = (os.getenv("MSC_USER") or os.getenv("DISTRIBUTOR_USER") or "wholesale.bizbridge@gmail.com").strip()
DIST_PASS = (os.getenv("MSC_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "msc_keepa_seen_asins.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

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

SEARCH_TERMS = [
    "starrett",
    "mitutoyo",
    "3m abrasive",
    "loctite",
    "norton grinding",
    "klein tools",
    "fluke",
    "lenox blade",
    "irwin drill",
    "crc lubricant",
    "permatex",
    "brady label",
    "panduit",
    "proto tools",
    "morse cutting",
]

MSC_MRO_BRANDS = [
    "Starrett",
    "Mitutoyo",
    "3M",
    "Loctite",
    "Norton",
    "Klein Tools",
    "Fluke",
    "Lenox",
    "Irwin",
    "CRC",
    "Permatex",
    "Brady",
    "Panduit",
    "Proto",
    "Stanley",
    "DeWalt",
    "Milwaukee",
    "Greenlee",
    "IDEAL",
    "Rust-Oleum",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for base in (DATA_DIR, ROOT_DIR / "data"):
        for fname in ("ip_blocklist.json", "ip_blacklist.json"):
            p = base / fname
            if not p.exists():
                continue
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, list):
                    blocked.update(str(b).strip().upper() for b in raw if b)
                elif isinstance(raw, dict):
                    for k in ("permanent_blocks", "brands"):
                        blocked.update(str(b).strip().upper() for b in raw.get(k, []) if isinstance(b, str) and b)
            except Exception:
                continue
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if not b_up or b_up in ("MSC", "MSC DIRECT", "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        return float(text) if float(text) > 0 else 0.0
    m = re.search(r"\\$?\\s*([\\d,]+(?:\\.\\d{1,2})?)", str(text or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:pack\\s*of|pk\\s*of|box\\s*of|package\\s*qty)\\s*:?\\s*(\\d+)|\\b(\\d+)[-\\s]?(?:pk|pack|bx)\\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []

    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 7:
            return
        if isinstance(node, list):
            for item in node:
                _walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return

        sku_raw = (
            node.get("mscPartNumber")
            or node.get("itemNumber")
            or node.get("partNumber")
            or node.get("sku")
        )
        mpn_raw = (
            node.get("mfrPartNumber")
            or node.get("manufacturerPartNumber")
            or node.get("mpn")
            or sku_raw
        )
        title_raw = (
            node.get("description")
            or node.get("shortDescription")
            or node.get("title")
            or node.get("name")
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("webPrice")
            or node.get("unitPrice")
            or node.get("listPrice")
            or node.get("price")
        )

        if sku_raw and title_raw and price_raw is not None:
            sku = str(sku_raw).strip().upper()
            mpn = str(mpn_raw or sku).strip().upper()
            title = re.sub(r"\\s+", " ", str(title_raw)).strip()
            brand = str(
                node.get("manufacturer")
                or node.get("brand")
                or node.get("brandName")
                or (title.split()[0] if title else "")
            ).strip()
            price = parse_price(price_raw)

            if len(sku) >= 4 and len(title) >= 5 and 1.0 <= price <= 500.0 and not is_blocked(brand, title, blocked):
                upc = normalize_upc(node.get("upc") or node.get("gtin") or "")
                pkg_raw = node.get("packageQuantity") or node.get("pkgQty")
                try:
                    case_qty = int(float(pkg_raw)) if pkg_raw else parse_pack_qty(title)
                except (TypeError, ValueError):
                    case_qty = parse_pack_qty(title)
                case_qty = max(1, case_qty)
                unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

                pdp_slug = str(node.get("url") or node.get("pdpUrl") or f"/product/details/{sku}").strip()
                direct_url = pdp_slug if pdp_slug.startswith("http") else urljoin(BASE_URL, pdp_slug)

                found.append(
                    {
                        "vendor": "MSC Direct",
                        "brand": brand,
                        "sku": sku,
                        "mpn": mpn,
                        "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
                        "upc": upc,
                        "gtin14": upc.zfill(14) if upc else "",
                        "title": title[:180],
                        "unit_cost": unit_cost,
                        "wholesale_cost": unit_cost,
                        "pack_price": round(price, 4),
                        "case_qty": case_qty,
                        "direct_url": direct_url,
                    }
                )

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


def harvest_rendered_cards(html: str, blocked: Set[str]) -> tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html, "html.parser")
    cards_found: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    for sc in soup.find_all("script"):
        stxt = sc.string or ""
        if "mscPartNumber" in stxt or "mfrPartNumber" in stxt:
            for m_obj in re.finditer(r"\\{[^{}]{40,1400}\\}", stxt):
                try:
                    cand = json.loads(m_obj.group(0))
                    cards_found.extend(extract_records_from_json_payload(cand, blocked))
                except Exception:
                    pass

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and "/product/details/" in href.lower() and href not in pdp_urls:
            pdp_urls.append(href)

    for card in soup.select("[class*='product'], [class*='search-result'], [data-testid*='product'], article, li"):
        link = card.find("a", href=True)
        if not link:
            continue
        href = urljoin(BASE_URL, link["href"].split("?")[0].split("#")[0])
        if "/product/details/" not in href.lower():
            continue
        card_text = re.sub(r"\\s+", " ", card.get_text(" ", strip=True))
        price = parse_price(card_text)
        if price <= 0 or len(card_text) < 12 or len(card_text) > 650:
            continue

        title_el = card.find(["h2", "h3", "h4"]) or link
        title = re.sub(r"\\s+", " ", title_el.get_text(" ", strip=True))
        if len(title) < 5:
            continue

        brand_m = re.search(r"(?:Brand|Manufacturer)\\s*:?\\s*([A-Za-z0-9&\\-\\s]{2,30})", card_text, re.I)
        brand = brand_m.group(1).strip() if brand_m else title.split()[0]
        if is_blocked(brand, title, blocked):
            continue

        msc_item = href.rstrip("/").split("/")[-1].upper()
        mpn_m = re.search(r"(?:Mfr\\s*Part\\s*#|MPN)\\s*:?\\s*([A-Z0-9\\-]{3,28})", card_text, re.I)
        mpn = (mpn_m.group(1) if mpn_m else msc_item).strip().upper()
        case_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        cards_found.append(
            {
                "vendor": "MSC Direct",
                "brand": brand,
                "sku": msc_item,
                "mpn": mpn,
                "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
                "upc": "",
                "gtin14": "",
                "title": title[:180],
                "unit_cost": unit_cost,
                "wholesale_cost": unit_cost,
                "pack_price": round(price, 4),
                "case_qty": case_qty,
                "direct_url": href,
            }
        )

    return cards_found, pdp_urls


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No MSC Direct portal rows scraped; skipping CSV/Parquet overwrite.")
        return
    df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"])
    raw_out = INCOMING_DIR / "MSC_Direct_Catalog.csv"
    idx_out = INDEXED_DIR / "MSC_Direct_Catalog.csv"
    norm_csv = INDEXED_DIR / "msc_normalized.csv"
    norm_pq = INDEXED_DIR / "msc_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception:
        pass
    logger.info("Saved %d MSC Direct SKUs to %s and %s", len(df), idx_out, norm_pq)


def keepa_request_with_retry(method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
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
                refill_ms = int(resp.json().get("refillIn") or 0)
                if refill_ms > 0:
                    wait_sec = max(20, int(refill_ms / 1000) + 6)
            except Exception:
                pass
            logger.info("[KEEPA-429] Token bucket empty (%d/15). Waiting %ds...", attempt, wait_sec)
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()
        tokens_left = data.get("tokensLeft")
        if isinstance(tokens_left, (int, float)) and tokens_left <= 35:
            time.sleep(35)
        return data
    raise RuntimeError("Keepa rate limit persisted.")


def post_leads_safe(leads: List[Dict[str, Any]]) -> None:
    if not WEBHOOK_URL or not leads:
        return
    s_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(s_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk = leads[i : i + 40]
            is_last = (i + 40) >= len(leads)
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


def run_msc_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 2) -> int:
    if not KEEPA_API_KEY:
        return 0

    clean_brands = [b for b in MSC_MRO_BRANDS if not is_blocked(b, b, blocked)]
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
            "current_BUY_BOX_SHIPPING_gte": 1400,
            "offerCountFBA_lte": 6,
            "current_COUNT_NEW_gte": 2,
            "buyBoxIsAmazon": False,
            "salesRankDrops30_gte": 20,
            "sort": [["salesRankDrops30", "desc"]],
            "perPage": 400,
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
            logger.info("[MSC-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 400:
                break
        except Exception as e:
            logger.warning("MSC Keepa Finder error: %s", e)
            break

    new_asins = [a for a in dict.fromkeys(candidate_asins) if a not in seen]
    if not new_asins:
        return 0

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
            title = str(prod.get("title") or "").strip()
            if len(asin) != 10 or not title or is_blocked(brand, title, blocked):
                continue

            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = ""
            for fld in ("upcList", "eanList"):
                for c in prod.get(fld) or []:
                    upc = normalize_upc(c)
                    if upc:
                        break
                if upc:
                    break

            pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
            if round(pkg_weight_g / 453.592, 2) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current = stats.get("current") or []
            avg90 = stats.get("avg90") or []
            bb_cents = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            avg90_cents = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_cents)
            bb = min(round(bb_cents / 100.0, 2), round(avg90_cents / 100.0, 2)) if avg90_cents > 0 else round(bb_cents / 100.0, 2)
            if bb < 14.0:
                continue

            mpn_clean = re.sub(r"[^A-Z0-9]", "", mpn.upper())
            real_cost = catalog_lookup.get(upc) or catalog_lookup.get(mpn_clean) or 0.0
            has_verified_cost = real_cost > 0.25

            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(fba + fbm, int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0))
            if total_sellers < 2 or not ((fba == 0 and fbm >= 2) or (1 <= fba <= 6)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_MONTHLY_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 15.0:
                continue

            pack_count = parse_pack_qty(title)
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.48, 2)
            ref_fee = round(bb * 0.12, 2)
            fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            fba_fee = round(base_fba * 1.035 + (0.38 if bb < 15.0 else 0.0), 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_UNIT_NET_PROFIT) or roi_pct < 18.0:
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_MONTHLY_PROFIT_POOL):
                continue

            lookup = mpn or upc or title[:45]
            msc_url = f"{BASE_URL}/browse/tn/?searchterm={quote_plus(lookup)}"
            lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
            conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA MRO DISCOVERY]"
            cost_label = f"Verified MSC Catalog COGS ${landed_cogs:.2f}" if has_verified_cost else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify MSC Quote)"

            qualified.append({
                "asin": asin,
                "title": title,
                "brand": brand.upper(),
                "pack_count": pack_count,
                "monthly_velocity": vel,
                "drops_90": drops_90,
                "competitive_fba": fba,
                "total_sellers": total_sellers,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "avg90_bb": round(avg90_cents / 100.0, 2),
                "wholesale_cost": landed_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": "MSC Direct",
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": msc_url,
                "notes": f"{cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {msc_url}",
            })
        time.sleep(1.5)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0

    if os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            row_map = {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": "MSC Direct",
                "confidence_tier": item["confidence_tier"],
                "mpn": item["mpn"],
                "upc": item["upc"],
                "wholesale_cost": item["wholesale_cost"],
                "buy_box_price": item["buy_box_price"],
                "net_profit": item["net_profit"],
                "roi_pct": item["roi_pct"],
                "roi_percent": item["roi_pct"],
                "monthly_velocity": item["monthly_velocity"],
                "monthly_profit_pool": item["monthly_profit_pool"],
                "sales_rank": item["sales_rank"],
                "notes": item["notes"],
                "direct_url": item["direct_url"],
                "status": item["status"],
                "created_at": now_iso,
                "updated_at": now_iso,
            }
            use_cols = [c for c in cols if c in row_map]
            cur.execute(
                f"INSERT OR REPLACE INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
                [row_map[c] for c in use_cols],
            )
        conn.commit()
        conn.close()

    post_leads_safe(qualified)
    logger.info("Saved & synced %d MSC Direct MRO leads.", len(qualified))
    return len(qualified)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=3000)
    parser.add_argument("--max-pages", type=int, default=4)
    parser.add_argument("--keepa-pages", type=int, default=2)
    parser.add_argument("--run-pipeline", action="store_true")
    args = parser.parse_args()

    blocked = load_blocked_brands()
    records_by_key: Dict[str, Dict[str, Any]] = {}

    def _add_records(items: List[Dict[str, Any]]) -> int:
        added = 0
        for rec in items:
            if len(records_by_key) >= args.max_items:
                break
            k = f"{rec['sku']}::{rec['title'][:60]}"
            if k not in records_by_key:
                records_by_key[k] = rec
                added += 1
        return added

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        sync_playwright = None

    if sync_playwright:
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
                locale="en-US",
                ignore_https_errors=True,
            )
            ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
            page = ctx.new_page()

            def _on_response(resp) -> None:
                try:
                    ct = (resp.headers.get("content-type") or "").lower()
                    if "json" not in ct or resp.status >= 400:
                        return
                    url_l = resp.url.lower()
                    if not any(k in url_l for k in ("product", "search", "catalog", "browse", "price", "graphql", "item")):
                        return
                    extracted = extract_records_from_json_payload(resp.json(), blocked)
                    if extracted:
                        added = _add_records(extracted)
                        if added > 0:
                            logger.info("Intercepted +%d SKUs from MSC JSON (%s) | total=%d", added, resp.url[:75], len(records_by_key))
                except Exception:
                    pass

            page.on("response", _on_response)

            try:
                page.goto(BASE_URL, timeout=35000, wait_until="domcontentloaded")
                page.wait_for_timeout(2500)
            except Exception as exc:
                logger.warning("MSC homepage warmup notice: %s", exc)

            if DIST_USER and DIST_PASS:
                try:
                    page.goto(f"{BASE_URL}/webapp/wcs/stores/servlet/LogonForm", timeout=30000, wait_until="domcontentloaded")
                    page.wait_for_timeout(1500)
                    user_loc = page.locator("input[name='logonId']:visible, input[type='email']:visible, input[type='text']:visible").first
                    pass_loc = page.locator("input[name='logonPassword']:visible, input[type='password']:visible").first
                    if user_loc.count() > 0 and pass_loc.count() > 0:
                        user_loc.fill(DIST_USER, timeout=10000)
                        pass_loc.fill(DIST_PASS, timeout=10000)
                        page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=10000)
                        page.wait_for_timeout(3500)
                except Exception as exc:
                    logger.warning("MSC Chromium login fallback: %s", exc)

            for term in SEARCH_TERMS:
                if len(records_by_key) >= args.max_items:
                    break
                # Try live search input on page 1 first (passes Akamai sensor), then paginated URLs
                search_box = page.locator(
                    "input[id*='search' i]:visible, input[name*='search' i]:visible, input[placeholder*='Search' i]:visible"
                ).first
                if search_box.count() > 0:
                    try:
                        search_box.click(timeout=5000)
                        search_box.fill(term, timeout=5000)
                        page.keyboard.press("Enter")
                        page.wait_for_timeout(3200)
                        cards, _ = harvest_rendered_cards(page.content(), blocked)
                        added = _add_records(cards)
                        if added > 0:
                            logger.info("MSC search-box '%s' -> +%d SKUs (total=%d)", term, added, len(records_by_key))
                            continue
                    except Exception:
                        pass

                for pg_num in range(1, args.max_pages + 1):
                    if len(records_by_key) >= args.max_items:
                        break
                    target = f"{BASE_URL}/browse/tn/?searchterm={quote_plus(term)}&page={pg_num}"
                    try:
                        resp = page.goto(target, timeout=30000, wait_until="domcontentloaded")
                        if not resp or resp.status >= 400:
                            break
                        page.wait_for_timeout(2200)
                        cards, pdps = harvest_rendered_cards(page.content(), blocked)
                        added = _add_records(cards)
                        logger.info("MSC Chromium '%s' p.%d -> +%d SKUs, %d PDPs (total=%d)", term, pg_num, added, len(pdps), len(records_by_key))
                        if not cards and not pdps and added == 0:
                            break
                    except Exception as exc:
                        logger.warning("MSC Chromium search notice on '%s' p.%d: %s", term, pg_num, exc)
                        break

            browser.close()

    rows = list(records_by_key.values())
    save_catalog(rows)

    catalog_lookup: Dict[str, float] = {}
    for r in rows:
        if r.get("upc"):
            catalog_lookup[r["upc"]] = float(r["unit_cost"])
        if r.get("clean_mpn"):
            catalog_lookup[r["clean_mpn"]] = float(r["unit_cost"])

    if not rows:
        logger.info("MSC Direct portal blocked/0 SKUs — running MSC Keepa-Finder MRO discovery fallback...")
    keepa_leads = run_msc_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
    logger.info("MSC Direct v3.2 complete: portal_skus=%d, keepa_leads=%d", len(rows), keepa_leads)

    if args.run_pipeline and (len(rows) > 0 or keepa_leads > 0):
        for cmd in (
            [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
            [sys.executable, str(ROOT_DIR / "tools" / "verify_catalog_match_integrity.py")],
            [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
        ):
            if Path(cmd[1]).exists():
                subprocess.run(cmd, check=False)


if __name__ == "__main__":
    main()
'''

Path("/app/tools/scrape_msc_direct.py").write_text(code.lstrip(), encoding="utf-8")
print("[OK] Installed tools/scrape_msc_direct.py v3.2 cleanly.")
PY
