#!/usr/bin/env python3
"""
AI Unmapped-Lead Distributor Scout Bot (v2.2 — .env Load + Word-Boundary Blocklist + ISO-8601 UTC + Wawak/WeinersLtd)
GitHub path: tools/ai_distributor_scout.py

Upgrades in v2.2:
- Adds `load_dotenv(ROOT_DIR / ".env", override=False)` so cron/CLI runs always load API keys & DB_PATH.
- Adds `wawak` / `wawak.com` and `weinersltd` / `weinersltd.com` to `BASELINE_EXISTING_DISTRIBUTORS`.
- Upgrades IP blocklist check in `fetch_unmapped_brand_batches()` to exact/word-boundary regex matching.
- Uses ISO-8601 UTC timestamps (`datetime.now(timezone.utc).isoformat()`) for `discovered_at`.
- Preserves v2.1 safer `gemini-2.5-flash-lite` default, guarded `ai_scout_attempts` lookup,
  relaxed `verify_domain_live()` (HTTP 200-499), detailed drop logging, WAL mode, 60s busy_timeout,
  and webhook lock.
"""

import fcntl
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Set, Tuple
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv
from google import genai
from google.genai import types

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=False)

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
DEALER_PROFILE_PATH = os.getenv("DEALER_PROFILE_PATH", "/app/data/dealer_profile.json")
IP_BLOCKLIST_PATH = os.getenv("IP_BLOCKLIST_PATH", "/app/data/ip_blocklist.json")
SHEET_WEBHOOK_URL = (
    os.getenv("GOOGLE_SHEETS_WEBHOOK_URL")
    or os.getenv("SHEET_WEBHOOK_URL")
    or os.getenv("BUY_LIST_WEBHOOK_URL")
    or os.getenv("APPS_SCRIPT_WEBHOOK_URL")
    or ""
)
WEBHOOK_LOCK = "/tmp/sheet_webhook.lock"
GEMINI_MODEL = os.getenv("GEMINI_SCOUT_MODEL", "gemini-2.5-flash-lite")
USE_GOOGLE_SEARCH = os.getenv("GEMINI_USE_SEARCH", "0").strip().lower() in {"1", "true", "yes"}
DEFAULT_MAX_BRANDS = int(os.getenv("AI_SCOUT_MAX_BRANDS", "50"))
DEFAULT_SLEEP_SEC = float(os.getenv("AI_SCOUT_SLEEP_SEC", "4.5"))
RETRY_DAYS = float(os.getenv("AI_SCOUT_RETRY_DAYS", "30"))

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
    "clearbrand", "clearbrand.com", "lollicup", "lollicupstore.com",
    "wawak", "wawak.com", "weinersltd", "weiners ltd", "weinersltd.com"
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


def is_brand_blocked(brand: str, blocked_brands: Set[str]) -> bool:
    """v2.2: Exact brand or word-boundary regex match on normalized brand only."""
    b_up = re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9&+\s-]", " ", (brand or "").upper())).strip()
    if not b_up or b_up in blocked_brands:
        return True if not b_up else True
    return any(
        len(blk) >= 4 and (b_up == blk or re.search(rf"\b{re.escape(blk)}\b", b_up))
        for blk in blocked_brands
    )


def verify_domain_live(domain: str, timeout: float = 8.0) -> Tuple[bool, str]:
    """
    Confirm the suggested distributor domain resolves and serves HTTP.
    Accepts any HTTP 200-499 response (WAF/Cloudflare often returns 403/406/429 to bots)
    and returns (ok, reason) for detailed drop logging.
    """
    if not domain or "." not in domain:
        return False, "invalid_domain_format"
    if domain in DOMAIN_CACHE:
        return DOMAIN_CACHE[domain]

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        )
    }
    last_reason = "unreachable"
    for scheme in ("https://", "http://"):
        url = f"{scheme}{domain}"
        try:
            resp = requests.head(url, headers=headers, timeout=timeout, allow_redirects=True)
            if 200 <= resp.status_code < 500 and resp.status_code not in (404, 410):
                DOMAIN_CACHE[domain] = (True, f"HTTP {resp.status_code}")
                return DOMAIN_CACHE[domain]
            last_reason = f"HTTP {resp.status_code}"
            if resp.status_code >= 500:
                resp_get = requests.get(url, headers=headers, timeout=timeout, allow_redirects=True, stream=True)
                if 200 <= resp_get.status_code < 500:
                    DOMAIN_CACHE[domain] = (True, f"HTTP {resp_get.status_code} (GET)")
                    return DOMAIN_CACHE[domain]
                last_reason = f"HTTP {resp_get.status_code} (GET)"
        except requests.exceptions.SSLError as e:
            last_reason = f"SSL_ERROR: {str(e)[:80]}"
        except requests.exceptions.ConnectTimeout:
            last_reason = f"CONNECT_TIMEOUT ({timeout}s)"
        except requests.exceptions.ReadTimeout:
            last_reason = f"READ_TIMEOUT ({timeout}s)"
        except requests.exceptions.ConnectionError as e:
            msg = str(e)
            if "Name or service not known" in msg or "nodename nor servname" in msg or "Failed to resolve" in msg:
                last_reason = "DNS_FAILURE"
            else:
                last_reason = f"CONNECTION_ERROR: {msg[:80]}"
        except Exception as e:
            last_reason = f"{type(e).__name__}: {str(e)[:80]}"

    DOMAIN_CACHE[domain] = (False, last_reason)
    return DOMAIN_CACHE[domain]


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


def is_excluded_distributor(name: str, domain: str, excluded_tokens: set, excluded_domains: set) -> Tuple[bool, str]:
    dom = normalize_domain(domain)
    nm = (name or "").strip().lower()
    if not dom and not nm:
        return True, "empty_name_and_domain"
    for ex_dom in excluded_domains:
        if dom == ex_dom or dom.endswith("." + ex_dom):
            return True, f"excluded_domain:{ex_dom}"
    for tok in excluded_tokens:
        if len(tok) >= 3 and re.search(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", nm):
            return True, f"excluded_token:{tok}"
    return False, ""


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
        conn.execute("CREATE TABLE IF NOT EXISTS ai_scout_attempts (brand TEXT PRIMARY KEY, at REAL)")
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


def fetch_unmapped_brand_batches(conn: sqlite3.Connection, max_brands: int = DEFAULT_MAX_BRANDS, reps_per_brand: int = 2):
    blocked_brands: Set[str] = set()
    if os.path.exists(IP_BLOCKLIST_PATH):
        try:
            with open(IP_BLOCKLIST_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            raw_list = (
                data.get("permanent_blocks", []) + data.get("blocked_brands", [])
                if isinstance(data, dict) else data
            )
            blocked_brands = {str(b).strip().upper() for b in raw_list if isinstance(b, str) and b}
            for e in (data.get("brands", []) if isinstance(data, dict) else []):
                if isinstance(e, str):
                    blocked_brands.add(e.strip().upper())
                elif isinstance(e, dict) and e.get("status") == "PERMANENT_BLOCK":
                    blocked_brands.add(str(e.get("brand", "")).strip().upper())
        except Exception:
            pass

    try:
        rows = conn.execute("""
            SELECT asin, brand, title, upc, mpn,
                   COALESCE(monthly_velocity, 0) AS vel,
                   COALESCE(buy_box_price, 0) AS bb,
                   COALESCE(monthly_profit_pool, COALESCE(net_profit, 0) * COALESCE(monthly_velocity, 0)) AS profit_pool,
                   'UNKNOWN' AS gating
            FROM verified_deals
            WHERE (vendor IS NULL OR TRIM(vendor) = '' OR LOWER(TRIM(vendor)) LIKE '%unmapped%')
              AND asin NOT IN (SELECT DISTINCT asin FROM ai_distributor_discoveries)
              AND UPPER(COALESCE(status, '')) NOT LIKE 'REJECTED%'
              AND UPPER(COALESCE(status, '')) NOT IN ('BLOCKED_IP_BRAND', 'DISMISSED')
            ORDER BY profit_pool DESC
            LIMIT 1500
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
            LIMIT 3000
        """).fetchall()
    except sqlite3.OperationalError as e:
        print(f"[WARN] Could not read candidate_cache (DB busy): {e}", flush=True)
        cc_rows = []

    try:
        recent = {
            r[0]
            for r in conn.execute(
                "SELECT brand FROM ai_scout_attempts WHERE at > ?",
                (time.time() - RETRY_DAYS * 86400,),
            )
        }
    except sqlite3.OperationalError as e:
        print(f"[WARN] Could not read ai_scout_attempts (DB busy): {e}", flush=True)
        recent = set()

    brand_groups = {}
    seen_asins = set()
    for r in list(rows) + list(cc_rows):
        asin, brand, title, upc, mpn, vel, bb, pool, gating = r
        if not asin or asin in seen_asins:
            continue
        b_key = (brand or "").strip()
        if not b_key or is_brand_blocked(b_key, blocked_brands) or b_key.upper() in recent:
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


def query_gemini_for_sku(client: genai.Client, sku: dict, excluded_tokens: set, excluded_domains: set, stats: dict):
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

    response = None
    for attempt in (1, 2):
        try:
            response = client.models.generate_content(model=GEMINI_MODEL, contents=prompt, config=config)
            break
        except Exception as e:
            err_msg = str(e)
            if attempt == 1 and ("429" in err_msg or "RESOURCE_EXHAUSTED" in err_msg):
                print(f"  [RATE LIMIT] {sku['brand']} ({sku['asin']}); sleeping 55s before retry...", flush=True)
                time.sleep(55)
                continue
            stats["gemini_errors"] += 1
            print(f"  [ERROR-GEMINI] {sku['brand']} ({sku['asin']}) model={GEMINI_MODEL}: {err_msg[:220]}", flush=True)
            return None

    raw_text = (response.text or "").strip()
    if not raw_text:
        stats["abstentions"] += 1
        print(f"  [ABSTAIN] {sku['brand']} ({sku['asin']}): empty response from Gemini", flush=True)
        return []

    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_text, flags=re.IGNORECASE | re.DOTALL).strip()
    try:
        parsed = json.loads(cleaned)
    except json.JSONDecodeError as e:
        stats["gemini_errors"] += 1
        print(f"  [ERROR-GEMINI] {sku['brand']} ({sku['asin']}) invalid JSON ({e}): {cleaned[:180]!r}", flush=True)
        return None

    raw_dists = parsed.get("distributors", [])
    if not raw_dists:
        stats["abstentions"] += 1
        print(f"  [ABSTAIN] {sku['brand']} ({sku['asin']}): Gemini returned empty distributors list", flush=True)
        return []

    clean_hits = []
    seen_domains = set()
    for item in raw_dists:
        dom = normalize_domain(item.get("domain") or item.get("product_url", ""))
        name = str(item.get("name", "")).strip()
        if not dom or dom in seen_domains:
            continue

        is_excl, excl_reason = is_excluded_distributor(name, dom, excluded_tokens, excluded_domains)
        if is_excl:
            stats["dropped_excluded"] += 1
            print(f"  [DROP-EXCLUDED] {sku['brand']} | {dom} ({name}) -> {excl_reason}", flush=True)
            continue

        is_live, live_reason = verify_domain_live(dom)
        if not is_live:
            stats["dropped_dead"] += 1
            print(f"  [DROP-DEAD] {sku['brand']} | {dom} ({name}) -> {live_reason}", flush=True)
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


def run_scout_cycle(max_brands: int = DEFAULT_MAX_BRANDS, sleep_sec: float = DEFAULT_SLEEP_SEC):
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
    print(
        f"[INFO] v2.2 | Mode={mode_label} | Model={GEMINI_MODEL} | max_brands={max_brands} | "
        f"sleep={sleep_sec}s | Loaded {len(batches)} brand batches (excluding {len(excluded_domains)} domains).",
        flush=True
    )

    stats = {
        "skus_queried": 0,
        "hits_saved": 0,
        "abstentions": 0,
        "dropped_excluded": 0,
        "dropped_dead": 0,
        "gemini_errors": 0,
    }

    now_iso = datetime.now(timezone.utc).isoformat()
    for brand, rep_skus, sibling_skus in batches:
        brand_distributor_votes = {}
        answered = False
        for sku in rep_skus:
            stats["skus_queried"] += 1
            try:
                hits = query_gemini_for_sku(client, sku, excluded_tokens, excluded_domains, stats)
                answered = answered or hits is not None
                hits = hits or []
                if hits:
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
                    stats["hits_saved"] += 1
                conn.commit()
            except sqlite3.OperationalError as e:
                print(f"[WARN] DB write skipped for {sku['asin']} ({brand}) - DB busy: {e}", flush=True)
            except Exception as e:
                print(f"[WARN] Scout failed for {sku['asin']} ({brand}): {e}", flush=True)
            finally:
                time.sleep(sleep_sec)

        if answered:
            try:
                conn.execute("INSERT OR REPLACE INTO ai_scout_attempts VALUES (?, ?)", (brand.upper(), time.time()))
                conn.commit()
            except sqlite3.OperationalError as e:
                print(f"[WARN] Could not record attempt for {brand}: {e}", flush=True)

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

    print(
        f"[SUMMARY] queried={stats['skus_queried']} | hits_saved={stats['hits_saved']} | "
        f"abstentions={stats['abstentions']} | dropped_excluded={stats['dropped_excluded']} | "
        f"dropped_dead={stats['dropped_dead']} | gemini_errors={stats['gemini_errors']}",
        flush=True
    )
    sync_discoveries_to_sheet(conn)
    conn.close()
    print("[DONE] AI Distributor Scout v2.2 cycle completed.", flush=True)


if __name__ == "__main__":
    run_scout_cycle()
