#!/usr/bin/env python3
"""
tools/jan11_opportunity_bot.py (v1.1 — Token-Paced Edition)
-----------------------------------------------------------
Standalone January 11, 2027 Product Bundling Policy Opportunity Monitor:
1. Mines existing `data/hunter_engine.db` (`candidate_cache` & `verified_deals`) + Keepa (`stock=1`, `offers=20`)
   for multi-SKU kits, bundles, and identical-item multipacks (Pack >= 2) with 0 to 8 FBA sellers.
2. Token-paced for 20 tokens/min Keepa plans (6 tok/offer page + 2 tok/stock=1 per ASIN):
   - 120-second startup stagger in daemon mode so `reverse_amazon_finder.py` never gets starved
   - 25-ASIN batch size with automatic `tokensLeft` pacing and `HTTP 429` `refillIn` backoff
3. Tracks live FBA stock depletion (`stock=1`) across competing FBA sellers to detect:
   - Competitor pre-Jan 11 liquidation (FBA units drying up without restock)
   - Policy-compliant opportunities (Manufacturer-packaged multi-SKU kits & identical-item multipacks)
4. Syncs results into a dedicated `Jan 11 Opportunity Funnel` tab in your Google Sheet via webhook
   (`action: SYNC_JAN11_OPPORTUNITIES`) and alerts Telegram when a listing crosses into active liquidation.

Usage:
  python3 tools/jan11_opportunity_bot.py --once        # Run a single scan & sync immediately
  python3 tools/jan11_opportunity_bot.py               # Run continuous daemon (checks every 6 hours)
"""

import os
import sys
import time
import json
import logging
import re
import fcntl
import sqlite3
import html
import argparse
import unicodedata
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Any, Set, Tuple
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from config import (
    calculate_continuous_velocity,
    get_verified_webhook_url,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] Jan11Bot: %(message)s"
)
logger = logging.getLogger("Jan11Bot")

LOCK_FILE_PATH = "/tmp/jan11_opportunity_bot.lock"

KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
WEBHOOK_URL = get_verified_webhook_url()

_raw_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip().strip('"').strip("'")
TELEGRAM_BOT_TOKEN = _raw_token[3:] if _raw_token.lower().startswith("bot") else _raw_token
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip().strip('"').strip("'")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = DATA_DIR / "hunter_engine.db"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"

# January 11, 2027 Policy Enforcement Date
JAN11_DEADLINE = datetime(2027, 1, 11, tzinfo=timezone.utc)

# Token-paced cadence tuned for 20 tokens/min Keepa plans (~1,200 tokens per 6h cycle)
STARTUP_DELAY_SEC = 120
DEFAULT_POLL_INTERVAL_SEC = 6 * 3600
MAX_KEEPA_STOCK_CHECKS_PER_RUN = 150
KEEPA_BATCH_SIZE = 25
INTER_BATCH_SLEEP_SEC = 15
MIN_TOKENS_BUFFER = 40

BUNDLE_OR_MULTIPACK_RE = re.compile(
    r"\b(pack|pk|bundle|kit|set|combo|variety|assortment|duo|trio|twin|pair|multi-?pack|\d+\s*x\s*\d+)\b",
    re.IGNORECASE
)

MULTI_SKU_KIT_RE = re.compile(
    r"\b(kit|set|combo|variety|assortment|starter|gift\s*set|maintenance\s*kit|service\s*kit|repair\s*kit|grooming\s*kit)\b",
    re.IGNORECASE
)

MEDIA_CATEGORY_GATED_BRANDS = {
    "WARNER HOME VIDEO",
    "WARNER BROS",
    "WARNER BROS.",
    "SONY MUSIC",
    "PARAMOUNT",
    "PARAMOUNT PICTURES",
}


def norm_unicode_upper(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode("ascii")
    return s.upper().strip()


def days_until_jan11() -> int:
    now = datetime.now(timezone.utc)
    return max(0, (JAN11_DEADLINE - now).days)


def acquire_singleton_lock():
    try:
        lock_file = open(LOCK_FILE_PATH, "w")
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return lock_file
    except (IOError, BlockingIOError):
        logger.warning("Another jan11_opportunity_bot.py instance is already running. Exiting.")
        sys.exit(0)


class Jan11Database:
    def __init__(self, db_path: Path = DB_PATH):
        self.db_path = db_path
        self._init_tables()

    def get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _init_tables(self):
        with closing(self.get_connection()) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jan11_opportunities (
                    asin TEXT PRIMARY KEY,
                    title TEXT,
                    brand TEXT,
                    bundle_type TEXT,
                    pack_qty INTEGER,
                    monthly_velocity INTEGER,
                    buy_box_price REAL,
                    landed_cogs REAL,
                    net_profit REAL,
                    roi_percent REAL,
                    monthly_pool REAL,
                    prev_fba_sellers INTEGER,
                    curr_fba_sellers INTEGER,
                    prev_fba_stock INTEGER,
                    curr_fba_stock INTEGER,
                    stock_delta INTEGER,
                    weeks_of_fba_cover REAL,
                    fbm_sellers INTEGER,
                    vendor TEXT,
                    opportunity_stage TEXT,
                    compliance_note TEXT,
                    alerted_liquidation INTEGER DEFAULT 0,
                    last_checked INTEGER
                )
            """)
            conn.commit()

    def load_seed_candidates(self, limit: int = MAX_KEEPA_STOCK_CHECKS_PER_RUN) -> List[Dict[str, Any]]:
        """Pulls bundle/multipack ASINs from jan11_opportunities, verified_deals, and candidate_cache."""
        seeds: Dict[str, Dict[str, Any]] = {}
        with closing(self.get_connection()) as conn:
            cur = conn.cursor()

            # 1. Existing tracked Jan 11 targets (prioritize oldest checked first)
            cur.execute("""
                SELECT asin, title, brand, pack_qty, monthly_velocity, buy_box_price,
                       landed_cogs, vendor, curr_fba_sellers, curr_fba_stock, last_checked
                FROM jan11_opportunities
                ORDER BY last_checked ASC
                LIMIT ?
            """, (limit,))
            for r in cur.fetchall():
                seeds[r["asin"]] = dict(r)

            # 2. Verified deals with Pack >= 2 or bundle/kit title
            cur.execute("""
                SELECT asin, title, brand, sales_rank, buy_box_price, wholesale_cost,
                       monthly_profit_pool, vendor
                FROM verified_deals
                ORDER BY monthly_profit_pool DESC
                LIMIT ?
            """, (limit * 2,))
            for r in cur.fetchall():
                asin = r["asin"]
                title = r["title"] or ""
                if asin not in seeds and BUNDLE_OR_MULTIPACK_RE.search(title):
                    seeds[asin] = {
                        "asin": asin,
                        "title": title,
                        "brand": r["brand"] or "",
                        "pack_qty": 2,
                        "monthly_velocity": 40,
                        "buy_box_price": r["buy_box_price"] or 0.0,
                        "landed_cogs": r["wholesale_cost"] or 0.0,
                        "vendor": r["vendor"] or "Verified Catalog",
                        "last_checked": 0,
                    }

            # 3. Candidate cache rows (including UNMAPPED_CANDIDATE & FILTERED with 5-8 FBA)
            cur.execute("""
                SELECT asin, title, brand, amazon_pack_qty, monthly_sold, drops_90,
                       sales_rank, current_bb, avg90_bb, wholesale_cost, matched_vendor, status
                FROM candidate_cache
                WHERE status NOT IN ('BLOCKED_IP_BRAND', 'HIGH_RETURN_CATEGORY', 'OVERWEIGHT', 'POOR_REVIEWS')
                  AND (amazon_pack_qty >= 2 OR title LIKE '%pack%' OR title LIKE '%kit%' OR title LIKE '%bundle%' OR title LIKE '%set%')
                ORDER BY monthly_sold DESC, sales_rank ASC
                LIMIT ?
            """, (limit * 3,))
            for r in cur.fetchall():
                asin = r["asin"]
                if asin in seeds:
                    continue
                bb = r["current_bb"] or r["avg90_bb"] or 0.0
                if bb < 13.50:
                    continue
                seeds[asin] = {
                    "asin": asin,
                    "title": r["title"] or "",
                    "brand": r["brand"] or "",
                    "pack_qty": max(2, int(r["amazon_pack_qty"] or 2)),
                    "monthly_velocity": int(r["monthly_sold"] or 0),
                    "buy_box_price": bb,
                    "landed_cogs": r["wholesale_cost"] or 0.0,
                    "vendor": r["matched_vendor"] or "Unmapped (Keepa Cache)",
                    "last_checked": 0,
                }

        ordered = sorted(seeds.values(), key=lambda x: x.get("last_checked", 0))
        return ordered[:limit]

    def get_previous_snapshot(self, asin: str) -> Optional[Dict[str, Any]]:
        with closing(self.get_connection()) as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT curr_fba_sellers, curr_fba_stock, alerted_liquidation
                FROM jan11_opportunities
                WHERE asin = ?
            """, (asin,))
            row = cur.fetchone()
            return dict(row) if row else None

    def upsert_opportunity(self, item: Dict[str, Any]):
        with closing(self.get_connection()) as conn:
            conn.execute("""
                INSERT INTO jan11_opportunities (
                    asin, title, brand, bundle_type, pack_qty, monthly_velocity,
                    buy_box_price, landed_cogs, net_profit, roi_percent, monthly_pool,
                    prev_fba_sellers, curr_fba_sellers, prev_fba_stock, curr_fba_stock,
                    stock_delta, weeks_of_fba_cover, fbm_sellers, vendor,
                    opportunity_stage, compliance_note, alerted_liquidation, last_checked
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    title = excluded.title,
                    brand = excluded.brand,
                    bundle_type = excluded.bundle_type,
                    pack_qty = excluded.pack_qty,
                    monthly_velocity = excluded.monthly_velocity,
                    buy_box_price = excluded.buy_box_price,
                    landed_cogs = excluded.landed_cogs,
                    net_profit = excluded.net_profit,
                    roi_percent = excluded.roi_percent,
                    monthly_pool = excluded.monthly_pool,
                    prev_fba_sellers = excluded.prev_fba_sellers,
                    curr_fba_sellers = excluded.curr_fba_sellers,
                    prev_fba_stock = excluded.prev_fba_stock,
                    curr_fba_stock = excluded.curr_fba_stock,
                    stock_delta = excluded.stock_delta,
                    weeks_of_fba_cover = excluded.weeks_of_fba_cover,
                    fbm_sellers = excluded.fbm_sellers,
                    vendor = excluded.vendor,
                    opportunity_stage = excluded.opportunity_stage,
                    compliance_note = excluded.compliance_note,
                    alerted_liquidation = excluded.alerted_liquidation,
                    last_checked = excluded.last_checked
            """, (
                item["asin"], item["title"], item["brand"], item["bundle_type"],
                item["pack_qty"], item["monthly_velocity"], item["buy_box_price"],
                item["landed_cogs"], item["net_profit"], item["roi_percent"],
                item["monthly_pool"], item["prev_fba_sellers"], item["curr_fba_sellers"],
                item["prev_fba_stock"], item["curr_fba_stock"], item["stock_delta"],
                item["weeks_of_fba_cover"], item["fbm_sellers"], item["vendor"],
                item["opportunity_stage"], item["compliance_note"],
                item["alerted_liquidation"], item["last_checked"]
            ))
            conn.commit()

    def get_all_active_opportunities(self, limit: int = 500) -> List[Dict[str, Any]]:
        with closing(self.get_connection()) as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT * FROM jan11_opportunities
                ORDER BY
                    CASE
                        WHEN opportunity_stage LIKE '%POST-JAN 11 VACUUM%' THEN 1
                        WHEN opportunity_stage LIKE '%LIQUIDATING NOW%' THEN 2
                        WHEN opportunity_stage LIKE '%WATCHING DEPLETION%' THEN 3
                        ELSE 4
                    END ASC,
                    monthly_pool DESC
                LIMIT ?
            """, (limit,))
            return [dict(r) for r in cur.fetchall()]


class Jan11OpportunityBot:
    def __init__(self):
        self.db = Jan11Database()
        self.blocked_brands: Set[str] = set()
        self._load_blocklist()

    def _load_blocklist(self):
        if PRIMARY_IP_FILE.exists():
            try:
                raw = json.loads(PRIMARY_IP_FILE.read_text(encoding="utf-8"))
                brand_list = raw if isinstance(raw, list) else raw.get("blocked_brands", raw.get("brands", []))
                self.blocked_brands = {norm_unicode_upper(b) for b in brand_list if b} - MEDIA_CATEGORY_GATED_BRANDS
                logger.info(f"Loaded {len(self.blocked_brands)} restricted brands into Jan 11 Opportunity Bot (925-Brand Shield).")
            except Exception as e:
                logger.error(f"Blocklist load error: {e}")

    def is_brand_blocked(self, brand: str) -> bool:
        b = norm_unicode_upper(brand)
        if not b or len(b) < 3:
            return True
        if b in MEDIA_CATEGORY_GATED_BRANDS:
            return False
        if b in self.blocked_brands:
            return True
        for entry in self.blocked_brands:
            if len(entry) >= 5 and (b.startswith(entry + " ") or (" " + entry) in b):
                return True
        return False

    def fetch_keepa_with_stock(self, asins: List[str]) -> List[Dict[str, Any]]:
        """Fetches Keepa product data with live `stock=1` offer counts, honoring 429 refillIn backoff."""
        if not KEEPA_API_KEY or not asins:
            return []

        batch = asins[:KEEPA_BATCH_SIZE]
        for attempt in range(4):
            try:
                r = requests.get(
                    "https://api.keepa.com/product",
                    params={
                        "key": KEEPA_API_KEY,
                        "domain": "1",
                        "asin": ",".join(batch),
                        "stats": "90",
                        "offers": "20",
                        "stock": "1",
                    },
                    timeout=50
                )
                if r.status_code == 200:
                    data = r.json()
                    tokens_left = int(data.get("tokensLeft", MIN_TOKENS_BUFFER))
                    if tokens_left < MIN_TOKENS_BUFFER:
                        refill_ms = int(data.get("refillIn", 60000))
                        wait_sec = max(65, int(refill_ms / 1000.0) + 5)
                        logger.info(f"Keepa tokens low ({tokens_left}); pausing {wait_sec}s for bucket refill...")
                        time.sleep(wait_sec)
                    return data.get("products", [])

                if r.status_code == 429:
                    refill_ms = 60000
                    tokens_left = 0
                    refill_rate = 20
                    try:
                        err_json = r.json()
                        refill_ms = int(err_json.get("refillIn", 60000))
                        tokens_left = int(err_json.get("tokensLeft", 0))
                        refill_rate = max(1, int(err_json.get("refillRate", 20)))
                    except Exception:
                        pass

                    # If tokensLeft is negative, wait long enough to recover above +50 tokens
                    deficit_sec = int((abs(min(0, tokens_left)) + 50) / refill_rate * 60)
                    wait_sec = max(int(refill_ms / 1000.0) + 5, min(900, deficit_sec))
                    logger.warning(
                        f"Keepa 429 rate limit (tokensLeft={tokens_left}, refillRate={refill_rate}/min); "
                        f"sleeping {wait_sec}s until refill (attempt {attempt + 1}/4)..."
                    )
                    time.sleep(wait_sec)
                    continue

                logger.warning(f"Keepa stock=1 HTTP {r.status_code}: {r.text[:160]}")
                return []
            except Exception as e:
                logger.error(f"Keepa stock=1 fetch error: {e}")
                time.sleep(10)

        return []

    def classify_bundle_policy(self, title: str, pack_qty: int) -> Tuple[str, str]:
        """Distinguishes identical-item multipacks vs. OEM multi-SKU kits vs. reseller bundles."""
        t = str(title or "")
        if MULTI_SKU_KIT_RE.search(t):
            return (
                "Multi-SKU Kit / Set",
                "OEM-packaged kits stay compliant post-Jan 11, 2027; reseller-assembled multi-SKU bundles face delisting."
            )
        if pack_qty >= 2:
            return (
                f"Identical {pack_qty}-Pack",
                "Excluded from Jan 11, 2027 multi-SKU bundling ban (identical items in single multipack)."
            )
        return (
            "Bundle / Multipack Candidate",
            "Verify manufacturer-sealed packaging vs. custom reseller bundle."
        )

    def evaluate_stock_snapshot(self, product: Dict[str, Any], seed: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        asin = product.get("asin", "")
        title = (product.get("title") or seed.get("title") or "").strip()
        brand = (product.get("brand") or seed.get("brand") or "").strip()

        if not asin or self.is_brand_blocked(brand):
            return None

        stats = product.get("stats") or {}
        current_prices = stats.get("current") or []
        avg90_prices = stats.get("avg90") or []

        curr_bb_cents = current_prices[18] if len(current_prices) > 18 and current_prices[18] and current_prices[18] > 0 else 0
        avg90_bb_cents = avg90_prices[18] if len(avg90_prices) > 18 and avg90_prices[18] and avg90_prices[18] > 0 else 0
        buy_box = round((curr_bb_cents or avg90_bb_cents) / 100.0, 2) or float(seed.get("buy_box_price") or 0.0)
        if buy_box < 13.50:
            return None

        drops_90 = stats.get("salesRankDrops90") or 0
        drops_30 = stats.get("salesRankDrops30") or 0
        bsr = current_prices[3] if len(current_prices) > 3 and current_prices[3] and current_prices[3] > 0 else 0
        monthly_vel = calculate_continuous_velocity(
            sales_rank=bsr,
            drops_30=drops_30,
            drops_90=drops_90,
            monthly_sold=product.get("monthlySold") or seed.get("monthly_velocity") or 0
        )
        if monthly_vel < 25:
            return None

        offers = product.get("offers") or []
        new_offers = [o for o in offers if o.get("condition") == 1]

        fba_offers = [o for o in new_offers if o.get("isFBA")]
        fbm_offers = [o for o in new_offers if not o.get("isFBA")]

        curr_fba_sellers = max(int(stats.get("offerCountFBA") or 0), len(fba_offers))
        fbm_sellers = len(fbm_offers)

        # Keep 0 to 8 FBA sellers (wider than main hunter's 0 or 2-4 window to spot liquidation early)
        if curr_fba_sellers > 8:
            return None

        # Sum live FBA stock across active FBA offers (`stockCSV` last element when `stock=1`)
        curr_fba_stock = 0
        for o in fba_offers:
            scsv = o.get("stockCSV") or []
            if len(scsv) >= 2 and isinstance(scsv[-1], int) and scsv[-1] > 0:
                curr_fba_stock += scsv[-1]
            else:
                curr_fba_stock += 5  # conservative fallback when stock count is masked

        pack_qty = max(2, int(product.get("packageQuantity") or product.get("numberOfItems") or seed.get("pack_qty") or 2))
        bundle_type, compliance_note = self.classify_bundle_policy(title, pack_qty)

        # Economics (use verified COGS if mapped, else conservative 38% landed estimate)
        raw_cogs = float(seed.get("landed_cogs") or 0.0)
        is_verified = raw_cogs > 0.10 and "UNMAPPED" not in str(seed.get("vendor", "")).upper()
        landed_cogs = round(raw_cogs, 2) if is_verified else round(buy_box * 0.38, 2)

        ref_fee = round(buy_box * 0.15, 2)
        fba_fee = round(max(4.15, buy_box * 0.17), 2)
        net_profit = round(buy_box - ref_fee - fba_fee - landed_cogs, 2)
        if net_profit < 2.25:
            return None

        roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
        eff_comp = max(1, curr_fba_sellers) if curr_fba_sellers > 0 else max(1, round(fbm_sellers * 0.45))
        our_share = max(1, round(monthly_vel / (eff_comp + 1)))
        monthly_pool = round(our_share * net_profit, 2)
        if monthly_pool < 180.0:
            return None

        prev = self.db.get_previous_snapshot(asin)
        prev_fba_sellers = prev["curr_fba_sellers"] if prev else curr_fba_sellers
        prev_fba_stock = prev["curr_fba_stock"] if prev else curr_fba_stock
        already_alerted = int(prev["alerted_liquidation"]) if prev else 0

        stock_delta = curr_fba_stock - prev_fba_stock
        weeks_cover = round((curr_fba_stock / max(1.0, monthly_vel / 4.33)), 1)

        if curr_fba_sellers <= 1 and fbm_sellers >= 2:
            stage = "[POST-JAN 11 VACUUM — 0-1 FBA LEFT]"
        elif curr_fba_stock <= 15 or weeks_cover <= 1.5 or (prev and stock_delta <= -10 and curr_fba_stock <= 25):
            stage = "[LIQUIDATING NOW — LOW FBA STOCK]"
        elif prev and (curr_fba_sellers < prev_fba_sellers or stock_delta < 0):
            stage = "[WATCHING DEPLETION — STOCK DROPPING]"
        else:
            stage = "[TRACKING PRE-JAN 11 TARGET]"

        should_alert = (
            ("LIQUIDATING NOW" in stage or "POST-JAN 11 VACUUM" in stage)
            and not already_alerted
        )

        record = {
            "asin": asin,
            "title": title,
            "brand": brand,
            "bundle_type": bundle_type,
            "pack_qty": pack_qty,
            "monthly_velocity": monthly_vel,
            "buy_box_price": buy_box,
            "landed_cogs": landed_cogs,
            "net_profit": net_profit,
            "roi_percent": roi_pct,
            "monthly_pool": monthly_pool,
            "prev_fba_sellers": prev_fba_sellers,
            "curr_fba_sellers": curr_fba_sellers,
            "prev_fba_stock": prev_fba_stock,
            "curr_fba_stock": curr_fba_stock,
            "stock_delta": stock_delta,
            "weeks_of_fba_cover": weeks_cover,
            "fbm_sellers": fbm_sellers,
            "vendor": seed.get("vendor") or ("Verified Catalog" if is_verified else "Unmapped (Match SKU)"),
            "opportunity_stage": stage,
            "compliance_note": compliance_note,
            "alerted_liquidation": 1 if (already_alerted or should_alert) else 0,
            "last_checked": int(time.time()),
        }
        self.db.upsert_opportunity(record)

        if should_alert:
            self.send_telegram_alert(record)

        return record

    def send_telegram_alert(self, item: Dict[str, Any]):
        if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
            return
        d_left = days_until_jan11()
        msg = (
            f"🚨 <b>JAN 11 OPPORTUNITY ALERT ({d_left}d to Policy Cutoff)</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 <b>Stage:</b> {html.escape(item['opportunity_stage'])}\n"
            f"📦 <a href=\"https://www.amazon.com/dp/{item['asin']}\">{html.escape(item['title'][:55])}</a>\n"
            f"🏷 <b>Brand:</b> <code>{html.escape(item['brand'])}</code> | <b>ASIN:</b> <code>{item['asin']}</code>\n"
            f"🧩 <b>Type:</b> {html.escape(item['bundle_type'])} ({item['pack_qty']}x)\n"
            f"📉 <b>FBA Stock:</b> {item['prev_fba_stock']} → <b>{item['curr_fba_stock']} units</b> ({item['weeks_of_fba_cover']} wks cover)\n"
            f"👥 <b>Sellers:</b> {item['curr_fba_sellers']} FBA / {item['fbm_sellers']} FBM | <b>Vel:</b> {item['monthly_velocity']} u/mo\n"
            f"💰 <b>Buy Box:</b> ${item['buy_box_price']:.2f} | <b>Net:</b> ${item['net_profit']:.2f} ({item['roi_percent']}% ROI)\n"
            f"🏊 <b>Est. Pool:</b> <b>${item['monthly_pool']:.2f}/mo</b> | <b>Source:</b> {html.escape(item['vendor'])}\n"
            f"━━━━━━━━━━━━━━━━━━━━"
        )
        try:
            requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML", "disable_web_page_preview": True},
                timeout=10
            )
        except Exception as e:
            logger.warning(f"Telegram Jan 11 alert error: {e}")

    def sync_to_google_sheet(self):
        if not WEBHOOK_URL:
            logger.warning("No WEBHOOK_URL configured; skipping Google Sheet sync.")
            return
        rows = self.db.get_all_active_opportunities(limit=500)
        if not rows:
            logger.info("No Jan 11 opportunities queued to sync yet.")
            return
        try:
            res = requests.post(
                WEBHOOK_URL,
                json={
                    "action": "SYNC_JAN11_OPPORTUNITIES",
                    "days_until_jan11": days_until_jan11(),
                    "opportunities": rows,
                },
                timeout=30,
                allow_redirects=True
            )
            logger.info(f"Synced {len(rows)} Jan 11 Opportunity Funnel rows to Google Sheets (HTTP {res.status_code}).")
        except Exception as e:
            logger.error(f"Google Sheet Jan 11 sync error: {e}")

    def run_cycle(self):
        logger.info(f"Starting Jan 11 Opportunity Funnel scan ({days_until_jan11()} days until Jan 11, 2027)...")
        seeds = self.db.load_seed_candidates(limit=MAX_KEEPA_STOCK_CHECKS_PER_RUN)
        if not seeds:
            logger.info("No bundle/multipack seed candidates found in hunter_engine.db yet.")
            return

        seed_map = {s["asin"]: s for s in seeds}
        asins = list(seed_map.keys())
        evaluated = 0

        for i in range(0, len(asins), KEEPA_BATCH_SIZE):
            batch = asins[i:i + KEEPA_BATCH_SIZE]
            products = self.fetch_keepa_with_stock(batch)
            for p in products:
                asin = p.get("asin", "")
                if asin in seed_map:
                    res = self.evaluate_stock_snapshot(p, seed_map[asin])
                    if res:
                        evaluated += 1
            if i + KEEPA_BATCH_SIZE < len(asins):
                time.sleep(INTER_BATCH_SLEEP_SEC)

        logger.info(f"Evaluated {evaluated} bundle/multipack listings with live FBA stock counts.")
        self.sync_to_google_sheet()

    def start(self):
        logger.info(
            f"Jan 11 Opportunity Bot v1.1 Active — Staggering {STARTUP_DELAY_SEC}s before first Keepa stock=1 sweep..."
        )
        time.sleep(STARTUP_DELAY_SEC)
        while True:
            try:
                self.run_cycle()
                time.sleep(DEFAULT_POLL_INTERVAL_SEC)
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.critical(f"Jan11Bot loop error: {e}")
                time.sleep(60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="January 11, 2027 Bundling Policy Opportunity Monitor")
    parser.add_argument("--once", action="store_true", help="Run a single scan and exit")
    args = parser.parse_args()

    _lock = acquire_singleton_lock()
    bot = Jan11OpportunityBot()
    if args.once:
        bot.run_cycle()
    else:
        bot.start()
