#!/usr/bin/env python3
"""
AI Unmapped-Lead Distributor Scout Bot (v1.8 - Anti-Hallucination Free Tier + 15 RPM Pacing)
GitHub path: tools/ai_distributor_scout.py

Updates in v1.8:
- Slowed default `sleep_sec` from 2.0s to 4.5s (~13 RPM) to stay under the Free Tier 15 RPM cap.
- Added a 1-time 55s backoff retry inside `query_gemini_for_sku()` on 429 / RESOURCE_EXHAUSTED errors.
- Designed for Gemini Free Tier (google_search disabled by default; toggle with GEMINI_USE_SEARCH=1).
- Forces `product_url` to root domain and `ai_estimated_unit_cost` to NULL in free-tier mode
  to eliminate fake deep links and hallucinated unit prices.
- Adds live HTTP domain verification (`verify_domain_live`) to drop dead/hallucinated domains.
- Instructs Gemini to abstain (return empty list) for obscure/private-label brands.
- Tags free-tier results as `BRAND_LEVEL_FREE_TIER` / `UNVERIFIED_FREE_TIER`.
- Keeps WAL mode, 60s busy_timeout, try/except DB write safety, and /tmp/sheet_webhook.lock.
"""

import fcntl
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests
from google import genai
from google.genai import types

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
DEALER_PROFILE_PATH = os.getenv("DEALER_PROFILE_PATH", "/app/data/dealer_profile.json")
IP_BLOCKLIST_PATH = os.getenv("IP_BLOCKLIST_PATH", "/app/data/ip_blocklist.json")
SHEET_WEBHOOK_URL = (
    os.getenv("GOOGLE_SHEETS_WEBHOOK_URL")
    or os.getenv("SHEET_WEBHOOK_URL")
    or os.getenv("BUY_LIST_WEBHOOK_URL")
    or os.getenv("APPS_SCRIPT_WEBHOOK_URL")
    or "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
)
WEBHOOK_LOCK = "/tmp/sheet_webhook.lock"
GEMINI_MODEL = os.getenv("GEMINI_SCOUT_MODEL", "gemini-3.5-flash-lite")
USE_GOOGLE_SEARCH = os.getenv("GEMINI_USE_SEARCH", "0").strip().lower() in {"1", "true", "yes"}

RETAIL_EXCLUDED_DOMAINS = {
    "amazon.com", "walmart.com", "ebay.com", "target.com", "homedepot.com",
    "lowes.com", "bestbuy.com", "costco.com", "samsclub.com", "wayfair.com",
    "etsy.com", "aliexpress.com", "temu.com", "shein.com", "chewy.com",
    "petco.com", "petsmart.com", "tractorsupply.com", "acehardware.com",
    "menards.com", "grainger.ca", "amazon.ca", "amazon.co.uk"
}

BASELINE_EXISTING_DISTRIBUTORS = {
    "bci", "bci supply", "msc", "msc direct", "mscdirect.com",
    "midland metal", "midlandmetal.com", "motion industries", "motion.com",
    "zoro", "zoro.com", "grainger", "grainger.com", "ferguson", "ferguson.com",
    "prime national", "primenational.com", "frontier co-op", "frontiercoop.com",
    "atlantic spice", "atlanticspice.com", "marlo beauty", "marlobeauty.com",
    "petedge", "petedge.com", "jb tools", "jbtools.com",
    "contour abrasives", "contarmarket", "contarmarket.com",
    "fastenal", "fastenal.com", "imperial dade", "imperialdade.com",
    "affirma", "affirma distributors", "ee distribution", "eedistribution.com",
    "clearbrand", "clearbrand.com", "lollicup", "lollicupstore.com"
}

DOMAIN_CACHE = {}


def normalize_domain(url_or_domain: str) -> str:
    if not url_or_domain:
        return ""
    raw = url_or_domain.strip().lower()
    if "://" not in raw:
        raw = "https://" + raw
    host = urlparse(raw).netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    return host


def verify_domain_live(domain: str, timeout: float = 5.0) -> bool:
    """Confirm the suggested distributor domain actually resolves and serves HTTP."""
    if not domain or "." not in domain:
        return False
    if domain in DOMAIN_CACHE:
        return DOMAIN_CACHE[domain]

    headers = {"User-Agent": "Mozilla/5.0 (compatible; MROScoutBot/1.8)"}
    ok = False
    for scheme in ("https://", "http://"):
        url = f"{scheme}{domain}"
        try:
            resp = requests.head(url, headers=headers, timeout=timeout, allow_redirects=True)
            if resp.status_code in (200, 301, 302, 403):
                ok = True
                break
            if resp.status_code in (405, 400):
                resp = requests.get(url, headers=headers, timeout=timeout, allow_redirects=True, stream=True)
                if resp.status_code in (200, 301, 302, 403):
                    ok = True
                    break
        except Exception:
            continue

    DOMAIN_CACHE[domain] = ok
    return ok


def load_existing_distributor_exclusions(conn: sqlite3.Connection):
    excluded_tokens = set(BASELINE_EXISTING_DISTRIBUTORS)
    excluded_domains = {d for d in BASELINE_EXISTING_DISTRIBUTORS if "." in d} | RETAIL_EXCLUDED_DOMAINS

    if os.path.exists(DEALER_PROFILE_PATH):
        try:
            with open(DEALER_PROFILE_PATH, "r", encoding="utf-8") as f:
                profile = json.load(f)
            for item in profile.get("distributors", []):
                name = str(item.get("name", "")).strip().lower()
                dom = normalize_domain(item.get("domain", "") or item.get("url", ""))
                if name:
                    excluded_tokens.add(name)
                if dom:
                    excluded_domains.add(dom)
        except Exception:
            pass

    try:
        cur = conn.execute(
            "SELECT DISTINCT vendor FROM verified_deals "
            "WHERE vendor IS NOT NULL AND TRIM(vendor) != '' AND LOWER(TRIM(vendor)) NOT LIKE '%unmapped%'"
        )
        for (dist,) in cur.fetchall():
            d_clean = str(dist).strip().lower()
            if d_clean:
                excluded_tokens.add(d_clean)
    except Exception:
        pass

    return excluded_tokens, excluded_domains


def is_excluded_distributor(name: str, domain: str, excluded_tokens: set, excluded_domains: set) -> bool:
    dom = normalize_domain(domain)
    nm = (name or "").strip().lower()
    if not dom and not nm:
        return True
    for ex_dom in excluded_domains:
        if dom == ex_dom or dom.endswith("." + ex_dom):
            return True
    for tok in excluded_tokens:
        if len(tok) >= 3 and (tok == nm or tok in nm or nm in tok):
            return True
    return False


def init_db(conn: sqlite3.Connection):
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS ai_distributor_discoveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                asin TEXT NOT NULL,
                brand TEXT,
                title TEXT,
                upc TEXT,
                mpn TEXT,
                hit_rank INTEGER NOT NULL,
                suggested_distributor TEXT NOT NULL,
                distributor_domain TEXT NOT NULL,
                product_url TEXT,
                ai_estimated_unit_cost REAL,
                ai_price_status TEXT DEFAULT 'UNVERIFIED_FREE_TIER',
                match_type TEXT DEFAULT 'BRAND_LEVEL_FREE_TIER',
                b2b_account_signals TEXT,
                confidence REAL DEFAULT 0.0,
                monthly_velocity REAL DEFAULT 0.0,
                buy_box_price REAL DEFAULT 0.0,
                est_monthly_profit_pool REAL DEFAULT 0.0,
                gating_status TEXT DEFAULT 'UNKNOWN',
                discovered_at TEXT NOT NULL,
                UNIQUE(asin, distributor_domain)
            )
        """)
        conn.commit()
    except sqlite3.OperationalError as e:
        print(f"[WARN] init_db skipped (DB busy): {e}", flush=True)


def enforce_catalog_price_precedence(conn: sqlite3.Connection):
    try:
        cur = conn.execute("""
            UPDATE ai_distributor_discoveries
            SET ai_estimated_unit_cost = NULL,
                ai_price_status = 'SUPERSEDED_BY_CATALOG'
            WHERE ai_price_status IN ('PROVISIONAL_PUBLIC_WEB', 'UNVERIFIED_FREE_TIER')
              AND asin IN (
                  SELECT asin FROM verified_deals
                  WHERE vendor IS NOT NULL
                    AND TRIM(vendor) != ''
                    AND LOWER(TRIM(vendor)) NOT LIKE '%unmapped%'
              )
        """)
        conn.commit()
        return cur.rowcount
    except sqlite3.OperationalError as e:
        print(f"[WARN] Skipping price precedence update (DB busy): {e}", flush=True)
        return 0


def fetch_unmapped_brand_batches(conn: sqlite3.Connection, max_brands: int = 20, reps_per_brand: int = 2):
    blocked_brands = set()
    if os.path.exists(IP_BLOCKLIST_PATH):
        try:
            with open(IP_BLOCKLIST_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            raw_list = (
                data.get("permanent_blocks", []) + data.get("blocked_brands", [])
                if isinstance(data, dict) else data
            )
            blocked_brands = {str(b).strip().upper() for b in raw_list if b}
        except Exception:
            pass

    try:
        rows = conn.execute("""
            SELECT asin, brand, title, upc, mpn,
                   COALESCE(monthly_velocity, 0) AS vel,
                   COALESCE(buy_box_price, 0) AS bb,
                   COALESCE(monthly_profit_pool, COALESCE(net_profit, 0) * COALESCE(monthly_velocity, 0)) AS profit_pool,
                   COALESCE(status, 'UNKNOWN') AS gating
            FROM verified_deals
            WHERE (vendor IS NULL OR TRIM(vendor) = '' OR LOWER(TRIM(vendor)) LIKE '%unmapped%')
              AND asin NOT IN (SELECT DISTINCT asin FROM ai_distributor_discoveries)
            ORDER BY profit_pool DESC
            LIMIT 1000
        """).fetchall()
    except sqlite3.OperationalError as e:
        print(f"[WARN] Could not read unmapped verified_deals (DB busy): {e}", flush=True)
        rows = []

    try:
        cc_rows = conn.execute("""
            SELECT asin, brand, title, upc, mpn,
                   COALESCE(monthly_sold, 0) AS vel,
                   COALESCE(current_bb, avg90_bb, 0) AS bb,
                   ROUND(COALESCE(monthly_sold, 0) * COALESCE(current_bb, avg90_bb, 0) * 0.20, 2) AS est_profit_pool,
                   'UNKNOWN' AS gating
            FROM candidate_cache
            WHERE COALESCE(current_bb, avg90_bb, 0) >= 12.00
              AND COALESCE(monthly_sold, 0) >= 20
              AND asin NOT IN (SELECT DISTINCT asin FROM verified_deals WHERE vendor IS NOT NULL AND TRIM(vendor) != '')
              AND asin NOT IN (SELECT DISTINCT asin FROM ai_distributor_discoveries)
            ORDER BY est_profit_pool DESC
            LIMIT 2000
        """).fetchall()
    except sqlite3.OperationalError as e:
        print(f"[WARN] Could not read candidate_cache (DB busy): {e}", flush=True)
        cc_rows = []

    brand_groups = {}
    seen_asins = set()
    for r in list(rows) + list(cc_rows):
        asin, brand, title, upc, mpn, vel, bb, pool, gating = r
        if not asin or asin in seen_asins:
            continue
        b_key = (brand or "").strip()
        if not b_key or b_key.upper() in blocked_brands:
            continue
        seen_asins.add(asin)
        brand_groups.setdefault(b_key, []).append({
            "asin": asin, "brand": b_key, "title": title or "",
            "upc": upc or "", "mpn": mpn or "",
            "vel": vel, "bb": bb, "pool": pool, "gating": gating
        })

    sorted_brands = sorted(
        brand_groups.items(),
        key=lambda kv: sum(x["pool"] for x in kv[1]),
        reverse=True
    )[:max_brands]

    return [(b, items[:reps_per_brand], items[reps_per_brand:]) for b, items in sorted_brands]


def query_gemini_for_sku(client: genai.Client, sku: dict, excluded_tokens: set, excluded_domains: set):
    if USE_GOOGLE_SEARCH:
        prompt = f"""
Find up to TOP 3 net-new legitimate B2B wholesale, industrial MRO, janitorial, foodservice, or specialty trade distributors in the USA that stock this exact commercial product or brand online:
- Brand: {sku['brand']}
- Product Title: {sku['title']}
- UPC: {sku['upc'] or 'N/A'}
- MPN: {sku['mpn'] or 'N/A'}
- Reference ASIN: {sku['asin']}

STRICT RULES:
1. EXCLUDE retail marketplaces and big-box consumer stores (Amazon, Walmart, eBay, Target, Home Depot, Lowe's, Chewy, Costco).
2. EXCLUDE these distributors already in our system: {', '.join(sorted(list(excluded_domains))[:30])}.
3. If a public unit price is visible on the distributor's product page, extract it as a float; otherwise return null.

Return ONLY valid JSON matching this exact structure (no markdown fences):
{{
  "distributors": [
    {{
      "name": "Distributor Name",
      "domain": "example.com",
      "product_url": "https://...",
      "public_unit_price": 14.50,
      "b2b_signals": "Wholesale Portal + Resale Cert Accepted",
      "confidence": 0.90
    }}
  ]
}}
"""
        config = types.GenerateContentConfig(
            tools=[types.Tool(google_search=types.GoogleSearch())],
            temperature=0.1,
        )
    else:
        prompt = f"""
You are a US B2B wholesale sourcing researcher. Identify up to TOP 3 well-established, REAL USA wholesale/trade distributors that are known to carry this brand's product category:
- Brand: {sku['brand']}
- Sample Product: {sku['title']}

ANTI-HALLUCINATION RULES:
1. Do NOT invent product URLs, SKUs, or prices. Return ONLY the distributor's real root domain (e.g., "kehe.com", "unfi.com", "phillipspet.com", "webstaurantstore.com").
2. If this brand looks like an obscure Amazon private-label brand with no known US wholesale distributor, ABSTAIN and return {{"distributors": []}}.
3. EXCLUDE retail marketplaces and big-box consumer stores (Amazon, Walmart, eBay, Target, Home Depot, Lowe's, Chewy, Costco).
4. EXCLUDE these distributors already in our system: {', '.join(sorted(list(excluded_domains))[:30])}.

Return ONLY valid JSON matching this exact structure (no markdown fences):
{{
  "distributors": [
    {{
      "name": "Distributor Name",
      "domain": "example.com",
      "b2b_signals": "B2B Wholesale Distributor",
      "confidence": 0.80
    }}
  ]
}}
"""
        config = types.GenerateContentConfig(
            temperature=0.0,
        )

    try:
        response = client.models.generate_content(
            model=GEMINI_MODEL,
            contents=prompt,
            config=config,
        )
    except Exception as e:
        if "429" in str(e) or "RESOURCE_EXHAUSTED" in str(e):
            print("  [RATE LIMIT] Hit 15 RPM cap; sleeping 55s before retry...", flush=True)
            time.sleep(55)
            response = client.models.generate_content(
                model=GEMINI_MODEL,
                contents=prompt,
                config=config,
            )
        else:
            raise

    text = (response.text or "").strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE | re.DOTALL).strip()
    parsed = json.loads(text)

    clean_hits = []
    seen_domains = set()
    for item in parsed.get("distributors", []):
        dom = normalize_domain(item.get("domain") or item.get("product_url", ""))
        name = str(item.get("name", "")).strip()
        if not dom or dom in seen_domains:
            continue
        if is_excluded_distributor(name, dom, excluded_tokens, excluded_domains):
            continue
        if not verify_domain_live(dom):
            print(f"  [DROP] Dead/unreachable domain filtered out: {dom}", flush=True)
            continue

        seen_domains.add(dom)
        if USE_GOOGLE_SEARCH:
            price = item.get("public_unit_price")
            try:
                price = float(price) if price is not None else None
            except (ValueError, TypeError):
                price = None
            product_url = item.get("product_url") or f"https://{dom}"
        else:
            price = None
            product_url = f"https://{dom}"

        clean_hits.append({
            "name": name or dom,
            "domain": dom,
            "product_url": product_url,
            "public_unit_price": price,
            "b2b_signals": str(item.get("b2b_signals") or "B2B Distributor"),
            "confidence": float(item.get("confidence") or 0.70),
        })
        if len(clean_hits) >= 3:
            break
    return clean_hits


def sync_discoveries_to_sheet(conn: sqlite3.Connection):
    if not SHEET_WEBHOOK_URL:
        print("[WARN] No Google Sheets webhook URL found in env; skipping sheet sync.", flush=True)
        return

    try:
        rows = conn.execute("""
            SELECT asin, brand, title, match_type, monthly_velocity, buy_box_price,
                   est_monthly_profit_pool, gating_status, hit_rank, suggested_distributor,
                   distributor_domain, product_url, ai_estimated_unit_cost, ai_price_status, b2b_account_signals
            FROM ai_distributor_discoveries
            ORDER BY est_monthly_profit_pool DESC, asin, hit_rank ASC
            LIMIT 750
        """).fetchall()
    except sqlite3.OperationalError as e:
        print(f"[WARN] Could not read ai_distributor_discoveries for sheet sync (DB busy): {e}", flush=True)
        return

    grouped = {}
    for r in rows:
        (asin, brand, title, mtype, vel, bb, pool, gating, rank, dist, dom, url, price, pstatus, b2b) = r
        entry = grouped.setdefault(asin, {
            "asin": asin, "brand": brand, "title": title, "match_type": mtype,
            "monthly_velocity": vel, "buy_box_price": bb, "est_monthly_profit_pool": pool,
            "gating_status": gating, "options": {}, "price_status": pstatus
        })
        entry["options"][str(rank)] = {
            "name": dist, "domain": dom, "url": url, "price": price, "b2b_signals": b2b
        }

    payload = {
        "action": "SYNC_AI_DISCOVERY",
        "leads": list(grouped.values())[:250]
    }
    lock_fd = None
    try:
        lock_fd = open(WEBHOOK_LOCK, "w")
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        resp = requests.post(SHEET_WEBHOOK_URL, json=payload, timeout=35, allow_redirects=True)
        print(f"[INFO] Synced {len(payload['leads'])} leads to AI Distributor Discovery (HTTP {resp.status_code}).", flush=True)
    except Exception as e:
        print(f"[WARN] Webhook sync failed: {e}", flush=True)
    finally:
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                lock_fd.close()
            except Exception:
                pass


def run_scout_cycle(max_brands: int = 20, sleep_sec: float = 4.5):
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY environment variable is missing.")

    mode_label = "GROUNDED_SEARCH" if USE_GOOGLE_SEARCH else "FREE_TIER_ROOT_DOMAIN_ONLY"
    match_type = "EXACT_SKU_VERIFIED" if USE_GOOGLE_SEARCH else "BRAND_LEVEL_FREE_TIER"
    price_status = "PROVISIONAL_PUBLIC_WEB" if USE_GOOGLE_SEARCH else "UNVERIFIED_FREE_TIER"

    client = genai.Client(api_key=api_key)
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA busy_timeout=60000;")
    init_db(conn)

    superseded = enforce_catalog_price_precedence(conn)
    if superseded:
        print(f"[INFO] Invalidated {superseded} provisional ScoutBot prices now superseded by real catalog mappings.", flush=True)

    excluded_tokens, excluded_domains = load_existing_distributor_exclusions(conn)
    batches = fetch_unmapped_brand_batches(conn, max_brands=max_brands, reps_per_brand=2)
    print(f"[INFO] Mode={mode_label} | Model={GEMINI_MODEL} | Loaded {len(batches)} brand batches (excluding {len(excluded_domains)} domains).", flush=True)

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for brand, rep_skus, sibling_skus in batches:
        brand_distributor_votes = {}
        for sku in rep_skus:
            try:
                hits = query_gemini_for_sku(client, sku, excluded_tokens, excluded_domains)
                print(f"[HIT] {brand} | {sku['asin']} -> {[h['domain'] for h in hits]}", flush=True)
                for idx, h in enumerate(hits, start=1):
                    conn.execute("""
                        INSERT OR REPLACE INTO ai_distributor_discoveries
                        (asin, brand, title, upc, mpn, hit_rank, suggested_distributor, distributor_domain,
                         product_url, ai_estimated_unit_cost, ai_price_status, match_type, b2b_account_signals,
                         confidence, monthly_velocity, buy_box_price, est_monthly_profit_pool, gating_status, discovered_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (
                        sku["asin"], sku["brand"], sku["title"], sku["upc"], sku["mpn"], idx,
                        h["name"], h["domain"], h["product_url"], h["public_unit_price"],
                        price_status, match_type, h["b2b_signals"], h["confidence"],
                        sku["vel"], sku["bb"], sku["pool"], sku["gating"], now_iso
                    ))
                    brand_distributor_votes.setdefault(h["domain"], h)
                conn.commit()
                time.sleep(sleep_sec)
            except sqlite3.OperationalError as e:
                print(f"[WARN] DB write skipped for {sku['asin']} ({brand}) - DB busy: {e}", flush=True)
            except Exception as e:
                print(f"[WARN] Scout failed for {sku['asin']} ({brand}): {e}", flush=True)

        top_brand_dists = list(brand_distributor_votes.values())[:3]
        if top_brand_dists and sibling_skus:
            try:
                for sib in sibling_skus:
                    for idx, h in enumerate(top_brand_dists, start=1):
                        conn.execute("""
                            INSERT OR IGNORE INTO ai_distributor_discoveries
                            (asin, brand, title, upc, mpn, hit_rank, suggested_distributor, distributor_domain,
                             product_url, ai_estimated_unit_cost, ai_price_status, match_type, b2b_account_signals,
                             confidence, monthly_velocity, buy_box_price, est_monthly_profit_pool, gating_status, discovered_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, 'BRAND_LEVEL_INFERRED', ?, ?, ?, ?, ?, ?, ?)
                        """, (
                            sib["asin"], sib["brand"], sib["title"], sib["upc"], sib["mpn"], idx,
                            h["name"], h["domain"], f"https://{h['domain']}", price_status,
                            h["b2b_signals"], round(h["confidence"] * 0.85, 2),
                            sib["vel"], sib["bb"], sib["pool"], sib["gating"], now_iso
                        ))
                conn.commit()
            except sqlite3.OperationalError as e:
                print(f"[WARN] Sibling DB write skipped for {brand} (DB busy): {e}", flush=True)

    sync_discoveries_to_sheet(conn)
    conn.close()
    print("[DONE] AI Distributor Scout cycle completed.", flush=True)


if __name__ == "__main__":
    run_scout_cycle()
