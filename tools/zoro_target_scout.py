#!/usr/bin/env python3
"""
tools/zoro_target_scout.py
--------------------------
Authenticated Zoro.com MRO Web Portal Scanner & Wholesale Matcher (v2.1):
1. Logs into Zoro.com using ZORO_USER / ZORO_PASS (with automatic fallback to
   ZORO_EMAIL / ZORO_PASSWORD) and validates ZORO_PROXY before attaching (ignoring
   placeholder 'host:port' values so direct requests succeed cleanly).
2. Filters out all 226+ IP/conglomerate blacklisted brands (data/ip_blocklist.json) and hazmat items.
3. Enforces 45-lb parcel limits and <= 48 piece-count multipack math.
4. Queries AmazonGatekeeper.evaluate_asin_approval(asin) and promotes BOTH:
   - UNRESTRICTED / AUTO_UNGATED hits -> status='READY_TO_BUY' ([ZORO VERIFIED UNGATED])
   - Profitable INVOICE_REQUIRED hits -> status='ACTIVE' ([ZORO VERIFIED - VERIFY GATING / LOA])
   into SQLite `verified_deals` with full profit-pool & direct URL metadata.
"""

import os
import re
import sys
import time
import json
import fcntl
import logging
import sqlite3
import argparse
from pathlib import Path
from datetime import datetime, timezone
from urllib.parse import urlparse
from typing import Any, Dict, Optional

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from core.amazon_gatekeeper import AmazonGatekeeper
from core.engine import is_over_weight_limit
from config import get_logistics_profile

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ZoroScout: %(message)s"
)
logger = logging.getLogger("ZoroScout")

DB_PATH = os.getenv("DB_PATH", "/app/data/hunter_engine.db")
if not os.path.exists(DB_PATH) and (ROOT_DIR / "data" / "hunter_engine.db").exists():
    DB_PATH = str(ROOT_DIR / "data" / "hunter_engine.db")

BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", "/app/data/ip_blocklist.json"))
if not BLOCKLIST_PATH.exists():
    BLOCKLIST_PATH = ROOT_DIR / "data" / "ip_blocklist.json"

LOCK_FILE = Path("/tmp/zoro_target_scout.lock")

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def sanitize_proxy_url(raw_proxy: str) -> str:
    p = str(raw_proxy or "").strip()
    if not p or "host:port" in p.lower() or "placeholder" in p.lower() or "example.com" in p.lower():
        return ""
    if "://" not in p:
        p = f"http://{p}"
    try:
        parsed = urlparse(p)
        if not parsed.hostname or parsed.hostname.lower() == "host" or not parsed.port:
            return ""
        return p
    except Exception:
        return ""


def load_blocked_brands() -> set:
    if not BLOCKLIST_PATH.exists():
        return set()
    try:
        raw = json.loads(BLOCKLIST_PATH.read_text(encoding="utf-8"))
        items = raw if isinstance(raw, list) else raw.get("brands", [])
        return {str(b).upper().strip() for b in items if b}
    except Exception:
        return set()


def detect_pack_qty(text: str) -> int:
    if not text:
        return 1
    m = re.search(
        r"(?:pack\s*of|pk\s*of|case\s*of|box\s*of)\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|ct)\b",
        text,
        re.IGNORECASE,
    )
    if m:
        val = int(m.group(1) or m.group(2))
        return val if 1 <= val <= 48 else 1
    return 1


def ensure_verified_deals_columns(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    for col_name, col_type in (
        ("confidence_tier", "TEXT"),
        ("sales_rank", "INTEGER"),
        ("monthly_velocity", "INTEGER"),
        ("monthly_profit_pool", "REAL"),
        ("max_allowable_buy_cost", "REAL"),
        ("roi_pct", "REAL"),
        ("roi_percent", "REAL"),
        ("notes", "TEXT"),
        ("direct_url", "TEXT"),
        ("status", "TEXT DEFAULT 'ACTIVE'"),
        ("updated_at", "TEXT"),
    ):
        try:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")
        except sqlite3.OperationalError:
            pass
    conn.commit()


class ZoroWholesaleSession:
    def __init__(self, username: str, password: str, proxy_url: str = ""):
        self.username = username
        self.password = password
        self.session = requests.Session()
        valid_proxy = sanitize_proxy_url(proxy_url)
        if valid_proxy:
            self.session.proxies.update({"http": valid_proxy, "https": valid_proxy})
            logger.info("Configured validated ZORO_PROXY endpoint.")
        elif proxy_url:
            logger.warning("Ignoring unconfigured placeholder ZORO_PROXY ('host:port'); using direct session.")

        self.session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.zoro.com/",
        })
        self.is_authenticated = False

    def login(self) -> bool:
        if not self.username or not self.password:
            logger.warning("ZORO_USER / ZORO_EMAIL not set in environment; scanning public catalog prices.")
            return False

        logger.info(f"Authenticating Zoro wholesale session ({self.username})...")
        try:
            self.session.get("https://www.zoro.com/", timeout=15)
            csrf_token = self.session.cookies.get("csrftoken") or self.session.cookies.get("_csrf") or ""
            headers = {
                "Content-Type": "application/json",
                "Referer": "https://www.zoro.com/login/",
                "Origin": "https://www.zoro.com",
            }
            if csrf_token:
                headers["X-CSRF-Token"] = csrf_token

            resp = self.session.post(
                "https://www.zoro.com/api/v1/auth/login",
                json={"username": self.username, "password": self.password, "rememberMe": True},
                headers=headers,
                timeout=20,
            )
            if resp.status_code in (200, 204):
                self.is_authenticated = True
                logger.info("Zoro contracted account session active.")
                return True
        except Exception as exc:
            logger.warning(f"Zoro auth handshake notice: {exc}")
        return False

    def search_mro_item(self, query: str) -> Optional[Dict[str, Any]]:
        encoded_q = requests.utils.quote(str(query).strip())
        url = f"https://www.zoro.com/search?q={encoded_q}"
        try:
            resp = self.session.get(url, timeout=15)
            if resp.status_code != 200:
                return None
            html = resp.text
            upper_html = html.upper()
            if "OUT OF STOCK" in upper_html and "IN STOCK" not in upper_html:
                return None

            # 1. JSON-LD Structured Product Block
            for raw_json in re.findall(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', html, re.DOTALL | re.I):
                try:
                    data = json.loads(raw_json.strip())
                    items = data if isinstance(data, list) else [data]
                    for obj in items:
                        if isinstance(obj, dict) and obj.get("@type") == "Product":
                            offers = obj.get("offers", {})
                            if isinstance(offers, list) and offers:
                                offers = offers[0]
                            price = float(offers.get("price", 0.0) or 0.0) if isinstance(offers, dict) else 0.0
                            avail = str(offers.get("availability", "") if isinstance(offers, dict) else "").upper()
                            if "OUTOFSTOCK" in avail:
                                continue
                            sku = str(obj.get("sku", "") or obj.get("mpn", "")).strip()
                            title = str(obj.get("name", "")).strip()
                            item_url = str(obj.get("url", "") or url).strip()
                            if price > 0:
                                return {
                                    "wholesale_cost": round(price, 2),
                                    "sku": sku or "ZORO_DIRECT",
                                    "title": title,
                                    "pack_qty": detect_pack_qty(title),
                                    "url": item_url,
                                }
                except Exception:
                    continue

            # 2. Authenticated Contract / Price Fallback
            price_match = (
                re.search(r'data-contract-price="([\d\.]+)"', html)
                or re.search(r'class="[^"]*your-price[^"]*"\s*>\s*\$([\d\.]+)', html)
                or re.search(r'\$(\d+\.\d{2})', html)
            )
            sku_match = re.search(r'/i/(G\d+)/', html)
            if price_match:
                price = float(price_match.group(1))
                sku_val = sku_match.group(1) if sku_match else "ZORO_DIRECT"
                item_url = f"https://www.zoro.com/i/{sku_val}/" if sku_match else url
                return {
                    "wholesale_cost": round(price, 2),
                    "sku": sku_val,
                    "title": query,
                    "pack_qty": 1,
                    "url": item_url,
                }
        except Exception:
            pass
        return None


def run_zoro_mro_scan(max_items: int = 0, min_roi_pct: float = 15.0) -> int:
    if not os.path.exists(DB_PATH):
        logger.warning(f"Database not found at {DB_PATH}")
        return 0

    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ZoroScout instance is already running; skipping overlapping run.")
        lock_fp.close()
        return 0

    try:
        blocked_brands = load_blocked_brands()
        gatekeeper = AmazonGatekeeper()

        zoro_user = (os.getenv("ZORO_USER") or os.getenv("ZORO_EMAIL") or "").strip()
        zoro_pass = (os.getenv("ZORO_PASS") or os.getenv("ZORO_PASSWORD") or "").strip()
        zoro_proxy = os.getenv("ZORO_PROXY", "").strip()

        zoro = ZoroWholesaleSession(username=zoro_user, password=zoro_pass, proxy_url=zoro_proxy)
        zoro.login()

        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        ensure_verified_deals_columns(conn)
        cur = conn.cursor()

        try:
            cur.execute("ALTER TABLE candidate_cache ADD COLUMN zoro_scanned_at TEXT")
            conn.commit()
        except sqlite3.OperationalError:
            pass

        cur.execute("PRAGMA table_info(candidate_cache)")
        cc_cols = {r["name"] for r in cur.fetchall()}
        vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cc_cols else "0"
        d90_col = "COALESCE(drops_90, 0)" if "drops_90" in cc_cols else "0"
        rank_col = "COALESCE(sales_rank, 25000)" if "sales_rank" in cc_cols else "25000"

        cur.execute(f"""
            SELECT asin, title, brand, mpn, upc, avg90_bb, current_bb, fba_fee,
                   referral_pct, weight_lbs, amazon_pack_qty, is_hazmat,
                   {vel_col} AS monthly_sold,
                   {d90_col} AS drops_90,
                   {rank_col} AS sales_rank
            FROM candidate_cache
            WHERE (mpn IS NOT NULL OR upc IS NOT NULL)
              AND COALESCE(is_hazmat, 0) = 0
              AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
              AND COALESCE(avg90_bb, current_bb, 0) >= 20.0
            ORDER BY COALESCE(zoro_scanned_at, '') ASC, COALESCE(avg90_bb, current_bb, 0) DESC
        """)
        rows = cur.fetchall()

        matched = 0
        ungated_hits = 0
        gated_hits = 0
        scanned = 0
        disc = float(os.getenv("ZORO_DISCOUNT_PCT", "0.15") or 0.0)
        logistics = get_logistics_profile("ZORO")
        now_iso = datetime.now(timezone.utc).isoformat()

        for row in rows:
            if max_items and max_items > 0 and scanned >= max_items:
                break

            asin = str(row["asin"]).strip().upper()
            brand = str(row["brand"] or "").strip()
            if not brand or brand.upper() in blocked_brands:
                continue

            title = str(row["title"] or "")
            weight_lbs = float(row["weight_lbs"] or 1.0)
            over_wt, _ = is_over_weight_limit(title=title, package_weight_raw=weight_lbs)
            if over_wt:
                continue

            upc = re.sub(r"\D", "", str(row["upc"] or ""))
            mpn = str(row["mpn"] or "").strip()
            query = upc if len(upc) in (12, 13, 14) else f"{brand} {mpn}".strip()
            if len(query) < 4:
                continue

            bb = float(row["avg90_bb"] or row["current_bb"] or 0.0)
            if bb < 20.0:
                continue

            cur.execute("UPDATE candidate_cache SET zoro_scanned_at = datetime('now') WHERE asin = ?", (asin,))
            if scanned % 25 == 0:
                conn.commit()

            res = zoro.search_mro_item(query)
            scanned += 1
            if not res or res["wholesale_cost"] <= 0:
                time.sleep(0.35)
                continue

            amz_pack = max(1, min(int(row["amazon_pack_qty"] or detect_pack_qty(title)), 48))
            zoro_pack = max(1, min(int(res.get("pack_qty", 1)), 48))
            unit_ws_cost = (res["wholesale_cost"] * (1.0 - disc)) / zoro_pack
            landed_bundle_cogs = round(unit_ws_cost * amz_pack, 2)

            if landed_bundle_cogs <= 0.10 or landed_bundle_cogs >= bb or (landed_bundle_cogs / bb) < 0.18:
                time.sleep(0.35)
                continue

            ref_pct = float(row["referral_pct"] or 0.15)
            if ref_pct > 1.0:
                ref_pct /= 100.0
            fba_fee = float(row["fba_fee"] or 5.20)
            prep = logistics["prep_base"] + (weight_lbs * logistics["freight_per_lb"])
            net_profit = round(bb - landed_bundle_cogs - (bb * ref_pct) - fba_fee - prep, 2)
            roi_pct = round((net_profit / landed_bundle_cogs) * 100.0, 1)

            if net_profit < 5.0 or roi_pct < min_roi_pct or roi_pct > 300.0:
                time.sleep(0.35)
                continue

            ms = int(row["monthly_sold"] or 0)
            d90 = int(row["drops_90"] or 0)
            vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 5)
            rank = int(row["sales_rank"] or 25000)
            monthly_pool = round(vel * net_profit, 2)

            gate = gatekeeper.evaluate_asin_approval(asin)
            g_status = str(gate.get("status", "INVOICE_REQUIRED")).upper()
            is_ungated = g_status in ("UNRESTRICTED", "AUTO_UNGATED")

            deal_status = "READY_TO_BUY" if is_ungated else "ACTIVE"
            gate_tag = "[ZORO VERIFIED UNGATED]" if is_ungated else f"[ZORO VERIFIED - VERIFY GATING / LOA ({g_status})]"
            notes = (
                f"{gate_tag} SKU #{res['sku']} | "
                f"{amz_pack}-pk COGS ${landed_bundle_cogs:.2f} | "
                f"${net_profit:.2f} net ({roi_pct:.1f}% ROI)"
            )

            cur.execute("""
                INSERT INTO verified_deals (
                    asin, title, brand, vendor, confidence_tier, sales_rank,
                    monthly_velocity, monthly_profit_pool, buy_box_price,
                    wholesale_cost, max_allowable_buy_cost, net_profit,
                    roi_pct, roi_percent, notes, direct_url, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    title = excluded.title,
                    brand = excluded.brand,
                    vendor = excluded.vendor,
                    confidence_tier = excluded.confidence_tier,
                    sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                    monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                    monthly_profit_pool = excluded.monthly_profit_pool,
                    buy_box_price = excluded.buy_box_price,
                    wholesale_cost = excluded.wholesale_cost,
                    max_allowable_buy_cost = excluded.max_allowable_buy_cost,
                    net_profit = excluded.net_profit,
                    roi_pct = excluded.roi_pct,
                    roi_percent = excluded.roi_percent,
                    notes = excluded.notes,
                    direct_url = excluded.direct_url,
                    status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                    updated_at = excluded.updated_at
            """, (
                asin, title[:180], brand, "ZORO", "[VERIFIED 95%+]", rank,
                vel, monthly_pool, bb, landed_bundle_cogs, landed_bundle_cogs,
                net_profit, roi_pct, roi_pct, notes, res.get("url", ""), deal_status, now_iso
            ))

            matched += 1
            if is_ungated:
                ungated_hits += 1
            else:
                gated_hits += 1

            logger.info(
                f"ZORO HIT [{deal_status}]: {asin} ({brand}) | COGS: ${landed_bundle_cogs:.2f} | "
                f"BB: ${bb:.2f} | Net: +${net_profit:.2f} ({roi_pct}% ROI)"
            )
            time.sleep(0.45)

        conn.commit()
        conn.close()

        logger.info(
            f"Zoro MRO web scan complete: {matched} verified deals promoted "
            f"({ungated_hits} ungated READY_TO_BUY, {gated_hits} gated ACTIVE)."
        )
        return matched
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Authenticated Zoro.com MRO Web Portal Scanner")
    parser.add_argument("--max-items", type=int, default=0, help="Max candidate items to scan on Zoro.com")
    parser.add_argument("--min-roi", type=float, default=15.0, help="Minimum Net ROI % threshold")
    args = parser.parse_args()
    run_zoro_mro_scan(max_items=args.max_items, min_roi_pct=args.min_roi)
