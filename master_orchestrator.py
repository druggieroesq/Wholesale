#!/usr/bin/env python3
"""
Master Orchestrator & Centralized Telegram Gateway (v7.9.15 Unblocked Scrapers + Duplicate-Guard + 30k Non-Contending Sheet Sync + AI Distributor Scout)
--------------------------------------------------------------------------------------------------------------------------------------------------------
Supervises dedicated background workers, persistent volume state, and continuous sheet growth:
1. ReverseAmazonHunter         (tools/reverse_amazon_finder.py — paused when Priority Gate or Scraper is active)
2. CrossCatalogMatcher         (tools/auto_cross_catalog_matcher_daemon.py --interval 1800)
3. WebDistributorScout         (tools/web_distributor_scout.py)
4. AutonomousRecruiter         (tools/autonomous_recruiter.py)
5. UnifiedCatalogSync          (tools/sync_distributor_catalogs.py --daemon)
6. AntiRegateDaemon            (tools/anti_regating_pulse_daemon.py --daemon)
7. SPAPIRestrictionsDaemon     (tools/sp_api_restrictions_daemon.py --loop --max-brands 100)
8. Embedded Threads:
  - HealthServer (+ /sheet-callback SQLite persistence)
  - MasterTelegramListener
  - TwoTierCatalogWatcher (recursive .rglob -> WHOLESALE_INDEXED + Motion/BCI specialized ingesters)
  - PeriodicSpecialtyScrapersWorker (auto-discovers ALL tools/scrape_*.py, triggers incremental sheet sync per vendor)
  - PeriodicEEDistributionWorker (guarded by Priority Gate + Exclusive Keepa Lock)
  - PeriodicZoroScoutWorker (guarded by Priority Gate + Exclusive Keepa Lock)
  - PeriodicBeautyMultipackWorker (guarded by Priority Gate + Exclusive Keepa Lock)
  - PeriodicAIDistributorScoutWorker (Gemini Search grounding, 0 Keepa tokens, runs every 4h)
  - PeriodicBacklogSheetSyncWorker (single-instance /proc + threading.Lock guarded, 75-row safe batching, 30k modeled cap)
  - PeriodicReorderWorker
"""

import os
import sys
import glob
import time
import fcntl
import json
import logging
import threading
import subprocess
import socket
import sqlite3
import re
import datetime
from pathlib import Path
from urllib.parse import urlparse, parse_qs
from http.server import HTTPServer, BaseHTTPRequestHandler
import requests
import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from config import (
    calculate_sliding_profit_floor,
    get_logistics_profile,
    validate_fba_competition,
    get_verified_webhook_url,
    MIN_MONTHLY_PROFIT_POOL
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MasterGateway: %(message)s"
)
logger = logging.getLogger("MasterGateway")

KEEPA_KEY = os.getenv("KEEPA_API_KEY", "").strip()

_raw_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip().strip('"').strip("'")
if _raw_token.lower().startswith("bot"):
    TELEGRAM_BOT_TOKEN = _raw_token[3:]
else:
    TELEGRAM_BOT_TOKEN = _raw_token

TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip().strip('"').strip("'")
BUY_LIST_WEBHOOK_URL = get_verified_webhook_url()

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
CATALOG_DIR = DATA_DIR / "catalogs"
REPORTS_DIR = DATA_DIR / "reports"
PO_DIR = DATA_DIR / "purchase_orders"
TELEGRAM_DECISIONS_FILE = DATA_DIR / "telegram_decisions.json"
LEAD_DECISIONS_FILE = DATA_DIR / "lead_decisions.json"
PRIORITY_GATE_STATE_FILE = DATA_DIR / "priority_catalog_gate_state.json"
KEEPA_EXCLUSIVE_LOCK_FILE = Path("/tmp/keepa_scraper_exclusive.lock")
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"
FALLBACK_IP_FILE = ROOT_DIR / "data" / "ip_blocklist.json"
SAVED_BUY_LIST_CSV = DATA_DIR / "saved_buy_list.csv"

WHOLESALE_INCOMING = CATALOG_DIR / "wholesale_catalogs" / "incoming"
WHOLESALE_INDEXED = CATALOG_DIR / "wholesale_catalogs" / "indexed"
MFR_INCOMING = CATALOG_DIR / "manufacturer_catalogs" / "incoming"
MFR_INDEXED = CATALOG_DIR / "manufacturer_catalogs" / "indexed"

HUNTER_LOG_FILE = DATA_DIR / "hunter_live.log"
SHEET_SYNC_LOG_FILE = REPORTS_DIR / "sheet_sync.log"
CROSS_CATALOG_LOG_FILE = REPORTS_DIR / "cross_catalog_daemon.log"
SCOUT_LOG_FILE = DATA_DIR / "scout_live.log"
AI_SCOUT_LOG_FILE = DATA_DIR / "ai_distributor_scout.log"
RECRUITER_LOG_FILE = DATA_DIR / "recruiter_live.log"
DRIVE_SYNC_LOG_FILE = DATA_DIR / "drive_sync.log"
REORDER_LOG_FILE = DATA_DIR / "reorder_po.log"
ANTI_REGATE_LOG_FILE = DATA_DIR / "anti_regate.log"
SP_API_RESTRICTIONS_LOG_FILE = REPORTS_DIR / "sp_api_restrictions.log"

REORDER_INTERVAL_SECONDS = int(os.getenv("REORDER_INTERVAL_SECONDS", 21600))
EE_DIST_INTERVAL_SECONDS = int(os.getenv("EE_DIST_INTERVAL_SECONDS", 43200))
ZORO_INTERVAL_SECONDS = int(os.getenv("ZORO_INTERVAL_SECONDS", 43200))
SPECIALTY_INTERVAL_SECONDS = int(os.getenv("SPECIALTY_INTERVAL_SECONDS", 21600))
BEAUTY_MULTIPACK_INTERVAL_SECONDS = int(os.getenv("BEAUTY_MULTIPACK_INTERVAL_SECONDS", 43200))
AI_SCOUT_INTERVAL_SECONDS = int(os.getenv("AI_SCOUT_INTERVAL_SECONDS", 14400))
BACKLOG_SYNC_INTERVAL_SECONDS = int(os.getenv("BACKLOG_SYNC_INTERVAL_SECONDS", 1800))
MAX_MODELED_SHEET_LEADS = int(os.getenv("MAX_MODELED_SHEET_LEADS", 30000))
SHEET_BATCH_SIZE = int(os.getenv("SHEET_BATCH_SIZE", 75))

EXTRA_DIRECT_BRAND_BLOCKS = {
    "JAKE SALES", "TOTOLY JAKE", "ICARCOVER", "SUMMIT HYDRAULICS",
    "OSLTWI", "LIONMAX", "JACKSON PALMER", "KKBESTPACK", "DURAMIC 3D",
    "ESUN", "FLUKE", "HONEYWELL", "RESMED"
}

for p in [REPORTS_DIR, DATA_DIR, CATALOG_DIR, PO_DIR, WHOLESALE_INCOMING, WHOLESALE_INDEXED, MFR_INCOMING, MFR_INDEXED]:
    p.mkdir(parents=True, exist_ok=True)

decisions_lock = threading.Lock()
ip_cache_lock = threading.Lock()
catalog_watch_lock = threading.Lock()
sheet_sync_spawn_lock = threading.Lock()
_IP_CACHE_DATA = None
_IP_CACHE_MTIME = 0
_KNOWN_CATALOG_MTIMES = {}
_PROCESSED_PO_FILES = set()


def is_script_running(script_fragment: str) -> bool:
    """Checks /proc to avoid launching duplicate background workers or backlog pushes."""
    my_pid = str(os.getpid())
    for cmd_file in glob.glob("/proc/[0-9]*/cmdline"):
        try:
            pid = Path(cmd_file).parent.name
            if pid == my_pid:
                continue
            raw = Path(cmd_file).read_bytes().replace(b"\x00", b" ").decode("utf-8", "ignore").strip()
            if script_fragment in raw:
                return True
        except Exception:
            continue
    return False


def is_keepa_priority_gate_active() -> tuple[bool, str]:
    """
    Returns (True, reason) ONLY when catalog_priority_gate.py is actively hydrating
    a live priority upload (state file updated within the last 15 minutes).
    Never deadlocks on historical backlog rows in catalog_ingest_queue.
    """
    if PRIORITY_GATE_STATE_FILE.exists():
        try:
            state = json.loads(PRIORITY_GATE_STATE_FILE.read_text(encoding="utf-8"))
            pending_keepa = int(state.get("pending_keepa", 0) or 0)
            if state.get("active") is True and pending_keepa > 0:
                updated_raw = str(state.get("updated_at") or "").strip()
                if updated_raw:
                    try:
                        ts = datetime.datetime.fromisoformat(updated_raw.replace("Z", "+00:00"))
                        age_sec = (datetime.datetime.now(datetime.timezone.utc) - ts).total_seconds()
                        if age_sec <= 900:
                            return True, f"Priority catalog gate active ({pending_keepa} pending Keepa items)"
                    except Exception:
                        pass
        except Exception:
            pass

    return False, ""


def is_another_keepa_worker_running(exclude_script: str = "") -> tuple[bool, str]:
    """Checks /proc for any active Keepa-consuming scraper, hydrator, or ReverseAmazonHunter process."""
    keepa_markers = (
        "scrape_",
        "zoro_target_scout.py",
        "ingest_eedistribution_catalog.py",
        "beauty_multipack_scout.py",
        "run_chained_distributors.sh",
        "ReverseAmazonHunter",
        "reverse_amazon_finder",
    )
    my_pid = str(os.getpid())
    for cmd_file in glob.glob("/proc/[0-9]*/cmdline"):
        try:
            pid = Path(cmd_file).parent.name
            if pid == my_pid:
                continue
            raw = Path(cmd_file).read_bytes().replace(b"\x00", b" ").decode("utf-8", "ignore").strip()
            if not raw:
                continue
            if exclude_script and exclude_script in raw:
                continue
            for marker in keepa_markers:
                if marker in raw:
                    return True, f"PID {pid} running ({marker})"
        except Exception:
            continue
    return False, ""


def acquire_keepa_exclusive_lock(owner_name: str):
    """
    Attempts a non-blocking exclusive OS file lock on /tmp/keepa_scraper_exclusive.lock.
    Returns open file handle on success, or None if another Keepa worker holds the lock.
    """
    try:
        fh = open(KEEPA_EXCLUSIVE_LOCK_FILE, "w")
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fh.write(f"{os.getpid()} {owner_name}\n")
        fh.flush()
        return fh
    except BlockingIOError:
        return None
    except Exception as exc:
        logger.warning(f"Keepa lock notice for {owner_name}: {exc}")
        return None


def release_keepa_exclusive_lock(fh):
    if fh is None:
        return
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        fh.close()
    except Exception:
        pass


def persist_sheet_decision_sqlite(action: str, asin: str, reason: str = "Sheet Quick Action") -> dict:
    asin = str(asin or "").strip().upper()
    action = str(action or "").strip().upper()
    if len(asin) != 10:
        return {"status": "error", "message": "Invalid ASIN"}

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    try:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS rejected_asins (
                asin TEXT PRIMARY KEY,
                reason TEXT,
                rejected_at TEXT
            )
        """)
        if action in ("REJECT_DEAL", "REJECT", "DISMISS"):
            cur.execute(
                "INSERT OR REPLACE INTO rejected_asins (asin, reason, rejected_at) VALUES (?, ?, ?)",
                (asin, reason, now_iso),
            )
            try:
                cur.execute(
                    "UPDATE verified_deals SET status = 'REJECTED', updated_at = ? WHERE asin = ?",
                    (now_iso, asin),
                )
            except Exception:
                pass
            conn.commit()
            conn.close()
            logger.info(f"Persisted REJECT_DEAL for {asin} into SQLite rejected_asins.")
            return {"status": "success", "action": "REJECT_DEAL", "asin": asin}

        if action in ("ACCEPT_DEAL", "ACCEPT", "APPROVE"):
            cur.execute("DELETE FROM rejected_asins WHERE asin = ?", (asin,))
            try:
                cur.execute(
                    "UPDATE verified_deals SET status = 'APPROVED', updated_at = ? WHERE asin = ?",
                    (now_iso, asin),
                )
            except Exception:
                pass
            conn.commit()
            conn.close()
            logger.info(f"Persisted ACCEPT_DEAL for {asin} into SQLite verified_deals.")
            return {"status": "success", "action": "ACCEPT_DEAL", "asin": asin}

        conn.close()
    except Exception as e:
        logger.warning(f"SQLite sheet decision error for {asin}: {e}")
    return {"status": "ignored", "action": action, "asin": asin}


class ReusableHTTPServer(HTTPServer):
    allow_reuse_address = True

    def server_bind(self):
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        super().server_bind()


class HealthCheckHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ["/health", "/", "/healthz"]:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"healthy","service":"wholesale_mro_engine","engine":"v7_9_15_unified"}')
        elif parsed.path == "/sheet-callback":
            qs = parse_qs(parsed.query)
            action = (qs.get("action") or [""])[0]
            asin = (qs.get("asin") or [""])[0]
            reason = (qs.get("reason") or ["Sheet Quick Action"])[0]
            res = persist_sheet_decision_sqlite(action, asin, reason)
            self._send_json(200, res)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/sheet-callback":
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception:
                payload = {}
            res = persist_sheet_decision_sqlite(
                payload.get("action", ""),
                payload.get("asin", ""),
                payload.get("reason", "Sheet Quick Action"),
            )
            self._send_json(200, res)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        return


def run_health_server():
    port = int(os.getenv("PORT", 8080))
    for attempt in range(5):
        try:
            server = ReusableHTTPServer(("0.0.0.0", port), HealthCheckHandler)
            logger.info(f"Native container /health & /sheet-callback listener running on port {port}.")
            server.serve_forever()
            break
        except OSError as e:
            logger.warning(f"Health server port {port} bind attempt {attempt+1} failed: {e}. Retrying in 2s...")
            time.sleep(2)


def get_ip_blocklist_path() -> Path:
    if PRIMARY_IP_FILE.exists():
        return PRIMARY_IP_FILE
    if FALLBACK_IP_FILE.exists():
        try:
            PRIMARY_IP_FILE.write_text(FALLBACK_IP_FILE.read_text(encoding="utf-8"), encoding="utf-8")
            return PRIMARY_IP_FILE
        except Exception:
            return FALLBACK_IP_FILE
    return PRIMARY_IP_FILE


def clean_brand_text(brand: str) -> str:
    if not brand:
        return ""
    b = str(brand).upper().strip()
    b = re.sub(r'[^A-Z0-9\s]', ' ', b)
    b = re.sub(r'\b(LLC|INC|CORP|CORPORATION|CO|COMPANY|LTD|HOLDINGS|USA|ENTERPRISES)\b', '', b)
    return re.sub(r'\s+', ' ', b).strip()


def load_ip_blocklist_cached() -> set:
    global _IP_CACHE_DATA, _IP_CACHE_MTIME
    target = get_ip_blocklist_path()
    if not target.exists():
        return {clean_brand_text(b) for b in EXTRA_DIRECT_BRAND_BLOCKS}

    try:
        mtime = target.stat().st_mtime
        with ip_cache_lock:
            if _IP_CACHE_DATA is not None and mtime == _IP_CACHE_MTIME:
                return _IP_CACHE_DATA

            raw = json.loads(target.read_text(encoding="utf-8"))
            brand_list = raw if isinstance(raw, list) else raw.get("brands", [])
            combined = list(brand_list) + list(EXTRA_DIRECT_BRAND_BLOCKS)
            normalized = {clean_brand_text(b) for b in combined if b}
            _IP_CACHE_DATA = normalized
            _IP_CACHE_MTIME = mtime
            logger.info(f"Loaded {len(_IP_CACHE_DATA)} normalized brands into active IP shield cache ({target}).")
            return _IP_CACHE_DATA
    except Exception as e:
        logger.error(f"Error reading IP blocklist: {e}")
        return _IP_CACHE_DATA or {clean_brand_text(b) for b in EXTRA_DIRECT_BRAND_BLOCKS}


def is_brand_ip_blocked(brand_name: str) -> bool:
    clean = clean_brand_text(brand_name)
    if not clean:
        return False
    blocked = load_ip_blocklist_cached()
    if clean in blocked:
        return True
    for b in blocked:
        if b and (b == clean or b in clean.split() or clean in b.split()):
            return True
    return False


def append_brand_to_blocklist(brand: str) -> bool:
    brand_raw = (brand or "").strip()
    if not brand_raw:
        return False
    target = get_ip_blocklist_path()
    brands_set = set(EXTRA_DIRECT_BRAND_BLOCKS)

    if target.exists():
        try:
            raw = json.loads(target.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                brands_set |= {str(b).strip().upper() for b in raw if str(b).strip()}
            elif isinstance(raw, dict):
                brands_set |= {str(b).strip().upper() for b in raw.get("brands", []) if str(b).strip()}
        except Exception:
            pass

    brand_upper = brand_raw.upper()
    if brand_upper not in brands_set:
        brands_set.add(brand_upper)
        target.write_text(json.dumps(sorted(list(brands_set)), indent=2), encoding="utf-8")
        logger.info(f"Appended brand '{brand_upper}' to IP blocklist at {target}")

        global _IP_CACHE_DATA
        with ip_cache_lock:
            _IP_CACHE_DATA = None
        return True
    return False


def load_telegram_decisions() -> dict:
    if TELEGRAM_DECISIONS_FILE.exists():
        try:
            d = json.loads(TELEGRAM_DECISIONS_FILE.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                return d
        except Exception:
            pass
    return {}


def save_telegram_decisions(data: dict):
    with decisions_lock:
        TELEGRAM_DECISIONS_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")


def find_lead_metadata(asin: str) -> dict:
    search_files = [
        LEAD_DECISIONS_FILE,
        REPORTS_DIR / "reverse_prime_monopoly_leads.json",
        REPORTS_DIR / "reverse_unmatched_targets.json",
        DATA_DIR / "hunter_engine.db"
    ]

    for sf in search_files[:3]:
        if not sf.exists():
            continue
        try:
            raw = json.loads(sf.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                match = next((item for item in raw if isinstance(item, dict) and item.get("asin") == asin), None)
                if match:
                    return match
            elif isinstance(raw, dict):
                if asin in raw:
                    return raw[asin]
                for v in raw.values():
                    if isinstance(v, dict) and v.get("asin") == asin:
                        return v
        except Exception:
            pass

    db_file = DATA_DIR / "hunter_engine.db"
    if db_file.exists():
        try:
            conn = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("""
                SELECT asin, title, brand, sales_rank, avg90_bb, current_bb, drops_90, monthly_sold,
                       amazon_pack_qty, referral_pct, fba_fee, weight_lbs, num_sellers, is_hazmat
                FROM candidate_cache WHERE asin = ?
            """, (asin,))
            row = cur.fetchone()
            if row:
                conn.close()
                bb = float(row["avg90_bb"] or row["current_bb"] or 0.0)
                sold_val = int(row["monthly_sold"] or 0)
                drops_val = int(row["drops_90"] or 0)
                monthly_units = int(sold_val) if sold_val > 0 else (max(1, round((drops_val / 3.0) * 1.15)) if drops_val > 0 else 0)
                brand_name = row["brand"] or "MRO Commercial"
                fba_sellers = max(0, int(row["num_sellers"] or 0))

                valid_comp, _, our_share = validate_fba_competition(monthly_units, fba_sellers)
                if not valid_comp:
                    our_share = monthly_units / max(1, fba_sellers + 1)

                logistics = get_logistics_profile(brand_name)
                weight = float(row["weight_lbs"] or 1.0)
                is_hazmat = bool(row["is_hazmat"])
                prep_base = logistics["prep_base"] + (0.60 if is_hazmat else 0.0)
                freight_rate = logistics["freight_per_lb"] + (0.20 if is_hazmat else 0.0)
                inbound_freight = round(weight * freight_rate, 2)
                total_prep = round(prep_base + inbound_freight + 0.27, 2)

                overhead = round((bb * float(row["referral_pct"] or 0.15)) + float(row["fba_fee"] or 4.15) + total_prep + (bb * 0.05), 2)
                payout = round(bb - overhead, 2)

                floor, req_roi = calculate_sliding_profit_floor(our_share)
                mac = round(max(0.0, payout - floor), 2)
                net_profit = round(payout - mac, 2)
                roi = round((net_profit / (mac + total_prep)) * 100.0, 1) if (mac + total_prep) > 0 else 0.0
                monthly_pool = round(our_share * net_profit, 2)

                return {
                    "asin": row["asin"],
                    "title": row["title"] or "Commercial SKU",
                    "brand": brand_name,
                    "pack_count": row["amazon_pack_qty"] or 1,
                    "sales_rank": row["sales_rank"] or 0,
                    "monthly_velocity": monthly_units,
                    "our_share_velocity": int(our_share),
                    "competitive_fba": fba_sellers,
                    "buybox_price": bb,
                    "wholesale_cost": mac,
                    "vendor": logistics["facility"],
                    "prep_facility": logistics["facility"],
                    "net_profit": net_profit,
                    "roi_percent": roi,
                    "profit_floor": floor,
                    "req_roi": req_roi,
                    "monthly_profit_pool": monthly_pool,
                    "gating_status": "UNGATED"
                }
            conn.close()
        except Exception:
            pass

    return {"asin": asin, "title": "Pending Manual Lookup", "brand": "MRO Commercial"}


def auto_seed_anti_regate_anchor(asin: str, brand: str, ref_price: float, vendor: str = "Wholesale"):
    try:
        from tools.anti_regating_pulse_daemon import load_registry, save_registry
        registry = load_registry()
        brands = registry.setdefault("monitored_brands", {})
        clean_brand = brand.strip()

        if clean_brand and clean_brand not in brands:
            brands[clean_brand] = {
                "distributor": vendor,
                "approved_date": str(datetime.date.today()),
                "requires_ungate": True,
                "anchor_asin": asin,
                "anchor_sku": f"KEEPER-{clean_brand[:6].upper().replace(' ', '')}-{asin}",
                "buy_box_reference": float(ref_price or 20.0),
                "last_pulse_date": str(datetime.date.today()),
                "active_pulse": False,
                "pulse_end_date": None
            }
            save_registry(registry)
            logger.info(f"Auto-registered brand anchor for Anti-Regate protection: {clean_brand} ({asin})")
    except Exception as e:
        logger.debug(f"Anti-regate auto-seed notice: {e}")


def append_to_buy_list_sheet(asin: str, status: str = "PENDING_VERIFICATION"):
    lead_data = find_lead_metadata(asin)
    brand = lead_data.get("brand", "MRO Commercial")

    if is_brand_ip_blocked(brand):
        logger.warning(f"Blocked ASIN {asin} from sheet write: Brand '{brand}' is in IP blocklist.")
        return

    title = lead_data.get("title", "Unknown")
    pack_count = lead_data.get("pack_count", lead_data.get("pack_qty", 1))
    sales_rank = lead_data.get("sales_rank", 0)
    buybox_price = lead_data.get("buybox_price", lead_data.get("target_prime_price", 0.0))
    wholesale_cost = lead_data.get("wholesale_cost", lead_data.get("unit_cost", 0.0))
    vendor = lead_data.get("vendor", "Distributor")
    net_profit = lead_data.get("net_profit", 0.0)
    roi_percent = lead_data.get("roi_percent", 0.0)
    gating_status = lead_data.get("gating_status", "UNGATED")
    monthly_pool = lead_data.get("monthly_profit_pool", 0.0)

    logistics = get_logistics_profile(vendor)

    try:
        csv_row = [
            asin, title, brand, pack_count, "MRO Commercial", sales_rank,
            lead_data.get("monthly_velocity", 0), lead_data.get("deal_rating", 85),
            buybox_price, wholesale_cost, vendor, f"https://www.amazon.com/dp/{asin}",
            "Yes" if "bci" in vendor.lower() else "No", wholesale_cost, logistics["facility"],
            f"Approved via Telegram - Net: ${net_profit:.2f} ({roi_percent:.1f}% ROI) | Pool: ${monthly_pool:.2f}/mo | Gate: {gating_status}",
            status
        ]

        df_row = pd.DataFrame([csv_row])
        if not SAVED_BUY_LIST_CSV.exists():
            df_row.to_csv(SAVED_BUY_LIST_CSV, index=False, header=False)
        else:
            df_row.to_csv(SAVED_BUY_LIST_CSV, mode="a", index=False, header=False)
        logger.info(f"Recorded ASIN {asin} [Status: {status}] to saved_buy_list.csv")
    except Exception as e:
        logger.error(f"Failed to record buy list CSV row: {e}")

    webhook_url = get_verified_webhook_url()
    if webhook_url:
        try:
            payload = {
                "action": "ADD_BUY_LEAD",
                "skip_sync": True,
                "asin": asin,
                "title": title,
                "brand": brand,
                "vendor": vendor,
                "prep_center": logistics["facility"],
                "buy_box_price": buybox_price,
                "wholesale_cost": wholesale_cost,
                "net_profit": net_profit,
                "roi_percent": roi_percent,
                "sales_rank": sales_rank,
                "monthly_velocity": lead_data.get("monthly_velocity", 0),
                "our_share_velocity": lead_data.get("our_share_velocity", 0),
                "monthly_profit_pool": monthly_pool,
                "status": status,
                "gating_status": gating_status,
                "order_url": f"https://www.amazon.com/dp/{asin}",
                "seller_check_url": f"https://sellercentral.amazon.com/product-search/search?q={asin}",
                "seller_approval_url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
                "notes": f"Pool: ${monthly_pool:.2f}/mo | Net: ${net_profit:.2f} ({roi_percent:.1f}% ROI) | Hub: {logistics['facility']}"
            }
            res = requests.post(webhook_url, json=payload, timeout=20, allow_redirects=True)
            logger.info(f"Google Sheet Webhook Sync for {asin}: HTTP {res.status_code}")
        except Exception as w_err:
            logger.warning(f"Google Sheet Webhook Sync Notice: {w_err}")


def verify_telegram_bot_identity() -> bool:
    if not TELEGRAM_BOT_TOKEN:
        logger.warning("No TELEGRAM_BOT_TOKEN configured.")
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getMe"
        res = requests.get(url, timeout=10)
        data = res.json()
        if data.get("ok"):
            bot_info = data.get("result", {})
            logger.info(f"Telegram Bot Verified: @{bot_info.get('username')} (ID: {bot_info.get('id')})")
            return True
        else:
            logger.error(f"Telegram Bot Verification FAILED: {data.get('description')}")
            return False
    except Exception as e:
        logger.error(f"Telegram Bot check exception: {e}")
        return False


def purge_lingering_webhooks():
    if not TELEGRAM_BOT_TOKEN:
        return
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/deleteWebhook"
        res = requests.post(url, json={"drop_pending_updates": True}, timeout=10)
        if res.json().get("ok"):
            logger.info("Telegram webhook cleanly purged. Polling worker ready.")
    except Exception as e:
        logger.warning(f"Webhook purge request warning: {e}")


def send_telegram_alert(text: str, reply_markup: dict = None) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": TELEGRAM_CHAT_ID,
            "text": text,
            "parse_mode": "Markdown",
            "disable_web_page_preview": True
        }
        if reply_markup:
            payload["reply_markup"] = reply_markup
        res = requests.post(url, json=payload, timeout=10)
        return res.json().get("ok", False)
    except Exception as e:
        logger.warning(f"Failed to send Telegram alert: {e}")
        return False


def run_master_telegram_listener():
    if not TELEGRAM_BOT_TOKEN or not verify_telegram_bot_identity():
        logger.warning("Telegram worker disabled due to missing/invalid token.")
        return

    purge_lingering_webhooks()
    logger.info("Exclusive Master Telegram polling loop active.")
    last_update_id = 0

    while True:
        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
            params = {"offset": last_update_id + 1, "timeout": 20}
            r = requests.get(url, params=params, timeout=25).json()

            for update in r.get("result", []):
                last_update_id = update["update_id"]
                cb = update.get("callback_query")
                if not cb:
                    continue

                cb_id = cb.get("id")
                data = cb.get("data", "")
                msg = cb.get("message", {})
                chat_id = msg.get("chat", {}).get("id")
                msg_id = msg.get("message_id")
                orig_text = msg.get("text", "")

                if data == "noop":
                    requests.post(
                        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery",
                        json={"callback_query_id": cb_id, "text": "This lead has already been reviewed.", "show_alert": False},
                        timeout=5
                    )
                    continue

                parts = data.split(":", 2)
                if len(parts) < 2:
                    continue

                action = parts[0]
                asin = parts[1].strip().upper()
                brand_context = parts[2].strip() if len(parts) > 2 else ""
                now_ts = int(time.time())

                with decisions_lock:
                    decisions = load_telegram_decisions()

                    if action == "BUYLIST":
                        decisions[asin] = {
                            "status": "PENDING_VERIFICATION",
                            "action": "BUY_LIST_INITIATED",
                            "timestamp": now_ts,
                            "verified": False,
                            "expires_ts": None
                        }
                        status_text = "QUEUED FOR BUY LIST"
                        append_to_buy_list_sheet(asin, status="PENDING_VERIFICATION")

                        lead_meta = find_lead_metadata(asin)
                        auto_seed_anti_regate_anchor(
                            asin=asin,
                            brand=lead_meta.get("brand", brand_context),
                            ref_price=lead_meta.get("buybox_price", 20.0),
                            vendor=lead_meta.get("vendor", "Wholesale")
                        )

                    elif action in ["BLOCKIP", "BLOCKAMAZON"]:
                        decisions[asin] = {
                            "status": "IP_BLOCKED",
                            "brand": brand_context,
                            "timestamp": now_ts,
                            "expires_ts": None
                        }
                        if brand_context:
                            append_brand_to_blocklist(brand_context)
                        tag = "BLOCKED AMAZON DIRECT" if action == "BLOCKAMAZON" else "BLOCKED IP"
                        status_text = f"{tag} ({brand_context})" if brand_context else tag

                    elif action in ["DENY", "PASS"]:
                        decisions[asin] = {
                            "status": "DENIED",
                            "timestamp": now_ts,
                            "expires_ts": now_ts + (180 * 86400)
                        }
                        persist_sheet_decision_sqlite("REJECT_DEAL", asin, "Telegram Declined")
                        status_text = "DECLINED (Muted 180 Days)"
                    else:
                        status_text = "REVIEWED"

                    save_telegram_decisions(decisions)

                    requests.post(
                        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery",
                        json={"callback_query_id": cb_id, "text": f"Saved: {status_text}", "show_alert": False},
                        timeout=5
                    )

                    locked_text = f"*[DECISION LOCKED: {status_text}]*\n--------------------\n" + orig_text
                    requests.post(
                        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText",
                        json={
                            "chat_id": chat_id,
                            "message_id": msg_id,
                            "text": locked_text,
                            "parse_mode": "Markdown",
                            "reply_markup": {
                                "inline_keyboard": [
                                    [{"text": f"{status_text}", "callback_data": "noop"}]
                                ]
                            }
                        },
                        timeout=5
                    )
                    logger.info(f"Feedback Action Logged: {asin} -> {status_text}")

        except Exception as e:
            logger.warning(f"Telegram polling exception: {e}")
            time.sleep(5)


def sync_distributor_database():
    bci_ingest = ROOT_DIR / "tools" / "ingest_bci_catalog.py"
    bci_index = WHOLESALE_INDEXED / "bci_normalized_index.csv"
    if bci_ingest.exists():
        bci_files = list(CATALOG_DIR.rglob("*BCI*.xlsx"))
        if bci_files:
            newest_bci = max(bci_files, key=lambda x: x.stat().st_mtime)
            if not bci_index.exists() or bci_index.stat().st_mtime < newest_bci.stat().st_mtime:
                logger.info(f"Indexing BCI Full Inventory workbook on startup: {newest_bci.name}...")
                try:
                    subprocess.run([sys.executable, str(bci_ingest), "--feed", str(newest_bci)], check=False, timeout=120)
                except Exception as exc:
                    logger.warning(f"BCI startup ingest notice: {exc}")

    for name in ["sync_distributor_catalogs.py", "distributor_credential_sync.py"]:
        sync_script = ROOT_DIR / "tools" / name
        if sync_script.exists():
            logger.info(f"Executing unified catalog & distributor sync via {name}...")
            try:
                subprocess.run([sys.executable, str(sync_script)], check=False, timeout=180)
            except Exception as exc:
                logger.warning(f"Distributor sync notice ({name}): {exc}")


def run_startup_match_and_hydration():
    """Runs CrossCatalogMatcher + Keepa hydration synchronously on startup before syncing the Google Sheet."""
    matcher_script = ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"
    if not matcher_script.exists():
        return
    logger.info("Running startup Cross-Catalog Match + Keepa Hydration pass across all indexed catalogs...")
    try:
        with open(CROSS_CATALOG_LOG_FILE, "a") as log_fp:
            subprocess.run(
                [sys.executable, "-u", str(matcher_script), "--run-once"],
                stdout=log_fp,
                stderr=log_fp,
                check=False,
                timeout=900,
            )
    except Exception as exc:
        logger.warning(f"Startup cross-catalog match & hydration notice: {exc}")


def trigger_incremental_sheet_append(reset_sync: bool = False):
    """Launches a single-instance sheet sync pass in safe 75-row batches up to 30,000 modeled leads."""
    with sheet_sync_spawn_lock:
        if is_script_running("push_full_backlog_to_sheet.py"):
            logger.debug("Skipping duplicate push_full_backlog_to_sheet.py spawn (already running).")
            return

        backlog_script = ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"
        if backlog_script.exists():
            try:
                cmd = [
                    sys.executable,
                    "-u",
                    str(backlog_script),
                    "--batch-size",
                    str(SHEET_BATCH_SIZE),
                    "--max-modeled",
                    str(MAX_MODELED_SHEET_LEADS),
                ]
                if reset_sync:
                    cmd.append("--reset-sync")
                log_fp = open(SHEET_SYNC_LOG_FILE, "a")
                subprocess.Popen(cmd, stdout=log_fp, stderr=log_fp)
            except Exception as exc:
                logger.warning(f"Incremental sheet append notice: {exc}")


def run_startup_backlog_backfill():
    """Streams all qualifying distributor & Keepa leads on startup with --reset-sync so every tab populates cleanly."""
    if not get_verified_webhook_url():
        return
    logger.info(
        f"Launching Full Distributor Backlog Streamer on startup "
        f"(--reset-sync --batch-size {SHEET_BATCH_SIZE} --max-modeled {MAX_MODELED_SHEET_LEADS})..."
    )
    trigger_incremental_sheet_append(reset_sync=True)


def run_periodic_backlog_sheet_sync_worker():
    """Periodically syncs newly hydrated distributor leads every 30m."""
    backlog_script = ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"
    if not backlog_script.exists():
        return

    logger.info(f"Periodic Distributor Sheet Growth Sync ACTIVE (Interval: {BACKLOG_SYNC_INTERVAL_SECONDS}s).")
    while True:
        time.sleep(BACKLOG_SYNC_INTERVAL_SECONDS)
        if is_script_running("push_full_backlog_to_sheet.py"):
            logger.info("Skipping scheduled backlog sync: push_full_backlog_to_sheet.py is already running.")
            continue
        try:
            logger.info(f"Running scheduled distributor backlog sync to Google Sheets ({SHEET_BATCH_SIZE}-row batches)...")
            with open(SHEET_SYNC_LOG_FILE, "a") as log_fp:
                subprocess.run(
                    [
                        sys.executable,
                        "-u",
                        str(backlog_script),
                        "--batch-size",
                        str(SHEET_BATCH_SIZE),
                        "--max-modeled",
                        str(MAX_MODELED_SHEET_LEADS),
                    ],
                    stdout=log_fp,
                    stderr=log_fp,
                    check=False,
                    timeout=3600,
                )
        except Exception as exc:
            logger.warning(f"Periodic backlog sync notice: {exc}")


def run_periodic_ai_distributor_scout_worker():
    """Runs Gemini Search-grounded AI Distributor Scout every 4h (0 Keepa tokens used)."""
    scout_script = ROOT_DIR / "tools" / "ai_distributor_scout.py"
    if not scout_script.exists():
        logger.info("tools/ai_distributor_scout.py not found. AI Distributor Scout worker in standby.")
        return

    logger.info(f"Periodic AI Distributor Scout Worker ACTIVE (Interval: {AI_SCOUT_INTERVAL_SECONDS}s).")
    time.sleep(60)

    while True:
        try:
            if not os.getenv("GEMINI_API_KEY", "").strip():
                logger.warning("GEMINI_API_KEY not set in Railway Variables; skipping AI Distributor Scout cycle.")
            elif is_script_running("ai_distributor_scout.py"):
                logger.info("AI Distributor Scout already running; skipping overlapping cycle.")
            else:
                logger.info("Running scheduled AI Distributor Scout cycle (Gemini Search grounding)...")
                with open(AI_SCOUT_LOG_FILE, "a") as log_fp:
                    env = os.environ.copy()
                    env["PYTHONUNBUFFERED"] = "1"
                    env["DATA_DIR"] = str(DATA_DIR)
                    env["GOOGLE_SHEETS_WEBHOOK_URL"] = get_verified_webhook_url()
                    subprocess.run(
                        [sys.executable, "-u", str(scout_script)],
                        stdout=log_fp,
                        stderr=log_fp,
                        env=env,
                        check=False,
                        timeout=1800,
                    )
        except Exception as exc:
            logger.warning(f"AI Distributor Scout worker exception: {exc}")

        time.sleep(AI_SCOUT_INTERVAL_SECONDS)


def trigger_candidate_rescore():
    logger.info("Triggering cross-catalog matcher, Keepa hydration, and incremental sheet sync...")
    matcher_script = ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"
    if matcher_script.exists() and not is_script_running("auto_cross_catalog_matcher_daemon.py"):
        try:
            with open(CROSS_CATALOG_LOG_FILE, "a") as log_fp:
                subprocess.run(
                    [sys.executable, "-u", str(matcher_script), "--run-once"],
                    stdout=log_fp,
                    stderr=log_fp,
                    check=False,
                    timeout=900,
                )
        except Exception as exc:
            logger.warning(f"Cross-catalog matcher trigger notice: {exc}")

    gate_active, _ = is_keepa_priority_gate_active()
    other_keepa, _ = is_another_keepa_worker_running()
    hunter_script = ROOT_DIR / "tools" / "reverse_amazon_finder.py"
    if (
        hunter_script.exists()
        and not gate_active
        and not other_keepa
        and not is_script_running("reverse_amazon_finder.py")
        and not is_script_running("ReverseAmazonHunter")
    ):
        try:
            log_fp = open(HUNTER_LOG_FILE, "a")
            subprocess.Popen(
                [sys.executable, "-u", str(hunter_script)],
                stdout=log_fp,
                stderr=log_fp,
            )
        except Exception as e:
            logger.warning(f"Failed to trigger background re-score: {e}")

    trigger_incremental_sheet_append(reset_sync=False)


def run_periodic_ee_distribution_worker():
    """Automatically scrapes ALL sellable EE Distribution brands on startup and every 12h."""
    ee_script = ROOT_DIR / "tools" / "ingest_eedistribution_catalog.py"
    if not ee_script.exists():
        logger.info("tools/ingest_eedistribution_catalog.py not found. EE Distribution worker in standby.")
        return

    logger.info(f"Periodic EE Distribution ALL-BRANDS Catalog Scraper ACTIVE (Interval: {EE_DIST_INTERVAL_SECONDS}s).")
    time.sleep(45)

    while True:
        try:
            gate_active, gate_reason = is_keepa_priority_gate_active()
            if gate_active:
                logger.info(f"Deferring EE Distribution catalog scrape: {gate_reason}. Rechecking in 180s...")
                time.sleep(180)
                continue

            other_active, other_reason = is_another_keepa_worker_running("ingest_eedistribution_catalog.py")
            if other_active:
                logger.info(f"Deferring EE Distribution catalog scrape: {other_reason}. Rechecking in 180s...")
                time.sleep(180)
                continue

            if not os.getenv("EE_DIST_EMAIL") or not os.getenv("EE_DIST_PASSWORD"):
                logger.warning("EE_DIST_EMAIL or EE_DIST_PASSWORD not set in Railway Variables; skipping EE scrape.")
            else:
                lock_fh = acquire_keepa_exclusive_lock("ingest_eedistribution_catalog.py")
                if lock_fh is None:
                    logger.info("Deferring EE Distribution catalog scrape: Keepa exclusive lock held. Rechecking in 180s...")
                    time.sleep(180)
                    continue
                try:
                    logger.info("Running scheduled EE Distribution ALL-BRANDS In-Stock catalog ingestion pass...")
                    res = subprocess.run(
                        [
                            sys.executable,
                            "-u",
                            str(ee_script),
                            "--all-brands",
                            "--max-pages",
                            "0",
                            "--max-pdps-per-brand",
                            "0",
                            "--freight-per-unit",
                            "0.85",
                            "--run-pipeline",
                        ],
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=7200,
                    )
                    if res.returncode == 0:
                        logger.info("EE Distribution ALL-BRANDS catalog ingestion pass completed successfully.")
                        trigger_candidate_rescore()
                    else:
                        logger.warning(f"EE Distribution scraper exited with code {res.returncode}:\n{res.stderr or res.stdout}")
                finally:
                    release_keepa_exclusive_lock(lock_fh)
        except Exception as e:
            logger.warning(f"EE Distribution worker exception: {e}")

        time.sleep(EE_DIST_INTERVAL_SECONDS)


def run_periodic_zoro_scout_worker():
    """Automatically scans Zoro.com MRO portal on startup (staggered 90s) and every 12h."""
    zoro_script = ROOT_DIR / "tools" / "zoro_target_scout.py"
    if not zoro_script.exists():
        logger.info("tools/zoro_target_scout.py not found. Zoro scout worker in standby.")
        return

    logger.info(f"Periodic Zoro.com MRO Portal Scanner ACTIVE (Interval: {ZORO_INTERVAL_SECONDS}s).")
    time.sleep(90)

    while True:
        try:
            gate_active, gate_reason = is_keepa_priority_gate_active()
            if gate_active:
                logger.info(f"Deferring Zoro MRO scan: {gate_reason}. Rechecking in 180s...")
                time.sleep(180)
                continue

            other_active, other_reason = is_another_keepa_worker_running("zoro_target_scout.py")
            if other_active:
                logger.info(f"Deferring Zoro MRO scan: {other_reason}. Rechecking in 180s...")
                time.sleep(180)
                continue

            if is_script_running("zoro_target_scout.py"):
                logger.info("Zoro full-catalog scan already active; skipping overlapping pass.")
                time.sleep(ZORO_INTERVAL_SECONDS)
                continue

            lock_fh = acquire_keepa_exclusive_lock("zoro_target_scout.py")
            if lock_fh is None:
                logger.info("Deferring Zoro MRO scan: Keepa exclusive lock held. Rechecking in 180s...")
                time.sleep(180)
                continue

            try:
                logger.info("Running scheduled Zoro.com MRO web portal scan pass...")
                res = subprocess.run(
                    [
                        sys.executable,
                        "-u",
                        str(zoro_script),
                        "--max-items",
                        "0",
                        "--min-roi",
                        "15.0",
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=21600,
                )
                if res.returncode == 0:
                    logger.info("Zoro.com MRO portal scan pass completed successfully.")
                    trigger_incremental_sheet_append(reset_sync=False)
                else:
                    logger.warning(f"Zoro scout exited with code {res.returncode}:\n{res.stderr or res.stdout}")
            finally:
                release_keepa_exclusive_lock(lock_fh)
        except Exception as e:
            logger.warning(f"Zoro scout worker exception: {e}")

        time.sleep(ZORO_INTERVAL_SECONDS)


def discover_specialty_scrapers():
    """
    Auto-discovers every `tools/scrape_*.py` plug-and-play distributor scraper so adding
    a new web distributor requires zero edits to master_orchestrator.py.
    """
    discovered = []
    seen_paths = set()
    for path_str in sorted(glob.glob(str(ROOT_DIR / "tools" / "scrape_*.py"))):
        p = Path(path_str)
        if p.name in ("scrape_template.py", "scrape_contarmarket_deals.py"):
            continue
        if p.is_file() and str(p.resolve()) not in seen_paths:
            seen_paths.add(str(p.resolve()))
            name = p.stem.replace("scrape_", "").title().replace("_", "")
            discovered.append((name, p))
    return discovered


def run_periodic_specialty_scrapers_worker():
    """Automatically runs all auto-discovered plug-and-play web distributor scrapers sequentially and syncs new rows."""
    logger.info(f"Periodic Plug-and-Play Web Scrapers ACTIVE (Interval: {SPECIALTY_INTERVAL_SECONDS}s).")
    time.sleep(30)

    while True:
        gate_active, gate_reason = is_keepa_priority_gate_active()
        if gate_active:
            logger.info(f"Deferring specialty scrapers: {gate_reason}. Rechecking in 180s...")
            time.sleep(180)
            continue

        other_active, other_reason = is_another_keepa_worker_running()
        if other_active:
            logger.info(f"Deferring specialty scrapers: {other_reason}. Rechecking in 180s...")
            time.sleep(180)
            continue

        active = discover_specialty_scrapers()
        if not active:
            logger.info("No tools/scrape_*.py scripts found. Specialty scraper worker in standby.")
            time.sleep(SPECIALTY_INTERVAL_SECONDS)
            continue

        lock_fh = acquire_keepa_exclusive_lock("periodic_specialty_scrapers")
        if lock_fh is None:
            logger.info("Deferring specialty scrapers: Keepa exclusive lock held. Rechecking in 180s...")
            time.sleep(180)
            continue

        try:
            logger.info(f"Running {len(active)} discovered distributor scraper(s) sequentially: {[n for n, _ in active]}")
            for name, script_path in active:
                gate_now, gate_msg = is_keepa_priority_gate_active()
                if gate_now:
                    logger.info(f"Pausing specialty scraper loop before {name}: {gate_msg}")
                    break

                try:
                    logger.info(f"Running scheduled live web scrape pass for {name} ({script_path.name})...")
                    res = subprocess.run(
                        [sys.executable, "-u", str(script_path)],
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=3600,
                    )
                    if res.returncode == 0:
                        logger.info(f"{name} live catalog scrape completed; triggering incremental sheet sync...")
                        trigger_incremental_sheet_append(reset_sync=False)
                    else:
                        logger.warning(f"{name} scraper exited with code {res.returncode}:\n{res.stderr or res.stdout}")
                except Exception as exc:
                    logger.warning(f"{name} scraper exception: {exc}")
                time.sleep(30)
        finally:
            release_keepa_exclusive_lock(lock_fh)

        time.sleep(SPECIALTY_INTERVAL_SECONDS)


def run_periodic_beauty_multipack_worker():
    """Hunts 0-FBA Beauty & Salon multipacks (>= 58% ROI, >= 50 u/mo) every 12h after Marlo Beauty scrapes."""
    beauty_script = ROOT_DIR / "tools" / "beauty_multipack_scout.py"
    if not beauty_script.exists():
        logger.info("tools/beauty_multipack_scout.py not found. Beauty multipack worker in standby.")
        return

    logger.info(f"Periodic Beauty Multipack Scout ACTIVE (Interval: {BEAUTY_MULTIPACK_INTERVAL_SECONDS}s).")
    time.sleep(210)

    while True:
        try:
            gate_active, gate_reason = is_keepa_priority_gate_active()
            if gate_active:
                logger.info(f"Deferring Beauty Multipack sweep: {gate_reason}. Rechecking in 180s...")
                time.sleep(180)
                continue

            other_active, other_reason = is_another_keepa_worker_running("beauty_multipack_scout.py")
            if other_active:
                logger.info(f"Deferring Beauty Multipack sweep: {other_reason}. Rechecking in 180s...")
                time.sleep(180)
                continue

            lock_fh = acquire_keepa_exclusive_lock("beauty_multipack_scout.py")
            if lock_fh is None:
                logger.info("Deferring Beauty Multipack sweep: Keepa exclusive lock held. Rechecking in 180s...")
                time.sleep(180)
                continue

            try:
                logger.info("Running scheduled Keepa + Marlo Beauty 0-FBA Multipack sweep...")
                res = subprocess.run(
                    [sys.executable, "-u", str(beauty_script), "--max-asins", "120"],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=600,
                )
                if res.returncode == 0:
                    logger.info("Beauty Multipack sweep completed successfully.")
                    trigger_incremental_sheet_append(reset_sync=False)
                else:
                    logger.warning(f"Beauty Multipack scout exited with code {res.returncode}:\n{res.stderr or res.stdout}")
            finally:
                release_keepa_exclusive_lock(lock_fh)
        except Exception as exc:
            logger.warning(f"Beauty Multipack worker exception: {exc}")

        time.sleep(BEAUTY_MULTIPACK_INTERVAL_SECONDS)


def run_catalog_watcher():
    logger.info("Unified Catalog Hot-Reload Watcher ACTIVE (Recursive Subfolders -> WHOLESALE_INDEXED).")
    normalizer_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
    motion_script = ROOT_DIR / "ingest_motion_catalog.py"
    bci_script = ROOT_DIR / "tools" / "ingest_bci_catalog.py"

    watch_targets = [
        (MFR_INCOMING, WHOLESALE_INDEXED, "MANUFACTURER"),
        (WHOLESALE_INCOMING, WHOLESALE_INDEXED, "WHOLESALE"),
        (CATALOG_DIR / "incoming", WHOLESALE_INDEXED, "WHOLESALE"),
    ]

    while True:
        try:
            detected_changes = False
            for in_dir, out_dir, tier in watch_targets:
                if not in_dir.exists():
                    continue
                for f in sorted(in_dir.rglob("*")):
                    if not f.is_file() or f.name.startswith(".") or f.name.startswith("~"):
                        continue
                    if f.suffix.lower() not in (".xlsx", ".xls", ".csv", ".tsv"):
                        continue
                    if "indexed" in f.parts or "normalized" in f.name.lower() or "processed" in f.parts:
                        continue

                    try:
                        mtime = f.stat().st_mtime
                        f_key = str(f.resolve())
                        if f_key not in _KNOWN_CATALOG_MTIMES or _KNOWN_CATALOG_MTIMES[f_key] < mtime:
                            time.sleep(1)

                            if "motion" in f.name.lower() and motion_script.exists():
                                logger.info(f"[MOTION OEM TIER] Motion feed detected: {f.name}. Routing to ingest_motion_catalog.py...")
                                cmd = [sys.executable, str(motion_script), "--feed", str(f)]
                                res = subprocess.run(cmd, capture_output=True, text=True, check=False)
                                if res.returncode == 0:
                                    logger.info(f"Successfully normalized Motion OEM catalog: {f.name}")
                                    _KNOWN_CATALOG_MTIMES[f_key] = mtime
                                    detected_changes = True
                                else:
                                    logger.error(f"Failed normalizing Motion feed {f.name}:\n{res.stderr or res.stdout}")
                                continue

                            if "bci" in f.name.lower() and bci_script.exists():
                                logger.info(f"[BCI WHOLESALE TIER] BCI inventory detected: {f.name}. Routing to ingest_bci_catalog.py...")
                                cmd = [sys.executable, str(bci_script), "--feed", str(f)]
                                res = subprocess.run(cmd, capture_output=True, text=True, check=False)
                                if res.returncode == 0:
                                    logger.info(f"Successfully normalized BCI catalog: {f.name}")
                                    _KNOWN_CATALOG_MTIMES[f_key] = mtime
                                    detected_changes = True
                                else:
                                    logger.error(f"Failed normalizing BCI feed {f.name}:\n{res.stderr or res.stdout}")
                                continue

                            vendor_override = ""
                            try:
                                rel = f.relative_to(in_dir)
                                if len(rel.parts) > 1:
                                    vendor_override = rel.parts[0].strip().upper()
                            except Exception:
                                pass

                            logger.info(f"[{tier} TIER] New price list detected: {f.name}. Auto-normalizing to {out_dir.name}...")
                            if normalizer_script.exists():
                                cmd = [sys.executable, str(normalizer_script), str(f), str(out_dir)]
                                if vendor_override:
                                    cmd.append(vendor_override)
                                res = subprocess.run(cmd, capture_output=True, text=True, check=False)
                                if res.returncode == 0:
                                    logger.info(f"Successfully normalized [{tier}]: {f.name} -> {out_dir.name}")
                                    _KNOWN_CATALOG_MTIMES[f_key] = mtime
                                    detected_changes = True
                                else:
                                    logger.error(f"Failed normalizing {f.name}:\n{res.stderr or res.stdout}")
                    except Exception as file_err:
                        logger.debug(f"Catalog scan file error: {file_err}")

            if detected_changes:
                trigger_candidate_rescore()

            time.sleep(15)
        except Exception as e:
            logger.warning(f"Catalog watcher loop notice: {e}")
            time.sleep(15)


def check_and_notify_new_purchase_orders():
    global _PROCESSED_PO_FILES
    if not PO_DIR.exists():
        return

    for po_file in PO_DIR.glob("PO-*.json"):
        if po_file.name in _PROCESSED_PO_FILES:
            continue

        try:
            data = json.loads(po_file.read_text(encoding="utf-8"))
            po_num = data.get("po_number", po_file.stem)
            distributor = data.get("distributor", "Wholesale")
            total_units = data.get("total_units", 0)
            total_cost = data.get("total_cost", 0.0)

            logistics = get_logistics_profile(distributor)
            destination_3pl = data.get("destination_3pl", logistics["facility"])
            line_items = data.get("line_items", [])

            item_preview = ""
            for item in line_items[:3]:
                strategy_tag = "Optimized Split" if item.get("inbound_strategy") == "AMAZON_OPTIMIZED_SPLIT" else f"Hub: {destination_3pl}"
                item_preview += f"\n- `{item.get('sku')}`: {item.get('reorder_quantity')} units ({item.get('case_breakdown')})\n  _{strategy_tag}_"

            msg = (
                f"*NEW PURCHASE ORDER GENERATED*\n"
                f"--------------------\n"
                f"*PO Number:* `{po_num}`\n"
                f"*Distributor:* `{distributor}`\n"
                f"*Total Volume:* `{total_units}` units (${total_cost:,.2f})\n"
                f"*Routing 3PL:* `{destination_3pl}`\n"
                f"--------------------\n"
                f"*Line Items:* {item_preview}\n\n"
                f"Work order JSON ready in `data/purchase_orders/{po_file.name}`."
            )
            send_telegram_alert(msg)
            _PROCESSED_PO_FILES.add(po_file.name)
            logger.info(f"Dispatched Telegram PO notification for {po_num}")
        except Exception as err:
            logger.warning(f"Error reading PO file {po_file.name}: {err}")


def run_periodic_reorder_worker():
    reorder_script = ROOT_DIR / "tools" / "reorder_po_generator.py"
    if not reorder_script.exists():
        logger.info("reorder_po_generator.py not found. Reorder daemon in standby.")
        return

    logger.info(f"Periodic Reorder & Pre-PO Worker ACTIVE (Interval: {REORDER_INTERVAL_SECONDS}s).")
    time.sleep(30)

    while True:
        try:
            logger.info("Running scheduled Inventory Reorder & Pre-PO Price-Scrub pass...")
            res = subprocess.run(
                [sys.executable, str(reorder_script)],
                capture_output=True,
                text=True,
                check=False,
                timeout=180
            )
            if res.returncode == 0:
                logger.info("Reorder evaluation pass completed successfully.")
                check_and_notify_new_purchase_orders()
            else:
                logger.warning(f"Reorder script completed with returncode {res.returncode}:\n{res.stderr or res.stdout}")
        except Exception as e:
            logger.warning(f"Reorder worker exception: {e}")

        time.sleep(REORDER_INTERVAL_SECONDS)


def spawn_worker(cmd_args: list, log_file: Path) -> subprocess.Popen:
    log_fp = open(log_file, "a")
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["DATA_DIR"] = str(DATA_DIR)
    env["BUY_LIST_WEBHOOK_URL"] = get_verified_webhook_url()
    env["GOOGLE_SHEET_WEBHOOK_URL"] = get_verified_webhook_url()
    return subprocess.Popen(
        cmd_args,
        stdout=log_fp,
        stderr=log_fp,
        env=env
    )


def main():
    logger.info(f"Initializing Master Pipeline Orchestrator v7.9.15 (DATA_DIR={DATA_DIR} | Webhook={get_verified_webhook_url()})...")

    load_ip_blocklist_cached()

    health_thread = threading.Thread(target=run_health_server, daemon=True)
    health_thread.start()

    telegram_thread = threading.Thread(target=run_master_telegram_listener, daemon=True)
    telegram_thread.start()

    sync_distributor_database()
    run_startup_match_and_hydration()
    run_startup_backlog_backfill()

    watcher_thread = threading.Thread(target=run_catalog_watcher, daemon=True)
    watcher_thread.start()

    ee_dist_thread = threading.Thread(target=run_periodic_ee_distribution_worker, daemon=True)
    ee_dist_thread.start()

    zoro_scout_thread = threading.Thread(target=run_periodic_zoro_scout_worker, daemon=True)
    zoro_scout_thread.start()

    specialty_thread = threading.Thread(target=run_periodic_specialty_scrapers_worker, daemon=True)
    specialty_thread.start()

    beauty_multipack_thread = threading.Thread(target=run_periodic_beauty_multipack_worker, daemon=True)
    beauty_multipack_thread.start()

    ai_scout_thread = threading.Thread(target=run_periodic_ai_distributor_scout_worker, daemon=True)
    ai_scout_thread.start()

    backlog_sync_thread = threading.Thread(target=run_periodic_backlog_sheet_sync_worker, daemon=True)
    backlog_sync_thread.start()

    reorder_thread = threading.Thread(target=run_periodic_reorder_worker, daemon=True)
    reorder_thread.start()

    workers = [
        ("ReverseAmazonHunter", [sys.executable, "-u", str(ROOT_DIR / "tools" / "reverse_amazon_finder.py")], HUNTER_LOG_FILE),
        ("CrossCatalogMatcher", [sys.executable, "-u", str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--interval", "1800"], CROSS_CATALOG_LOG_FILE),
        ("WebDistributorScout", [sys.executable, "-u", str(ROOT_DIR / "tools" / "web_distributor_scout.py")], SCOUT_LOG_FILE),
        ("AutonomousRecruiter", [sys.executable, "-u", str(ROOT_DIR / "tools" / "autonomous_recruiter.py")], RECRUITER_LOG_FILE),
        ("UnifiedCatalogSync", [sys.executable, "-u", str(ROOT_DIR / "tools" / "sync_distributor_catalogs.py"), "--daemon"], DRIVE_SYNC_LOG_FILE),
        ("AntiRegateDaemon", [sys.executable, "-u", str(ROOT_DIR / "tools" / "anti_regating_pulse_daemon.py"), "--daemon"], ANTI_REGATE_LOG_FILE),
        ("SPAPIRestrictionsDaemon", [sys.executable, "-u", str(ROOT_DIR / "tools" / "sp_api_restrictions_daemon.py"), "--loop", "--max-brands", "100"], SP_API_RESTRICTIONS_LOG_FILE),
    ]
    procs = {name: None for name, _, _ in workers}
    keepa_bound_workers = {"ReverseAmazonHunter"}

    while True:
        try:
            gate_active, gate_reason = is_keepa_priority_gate_active()
            other_keepa, other_reason = is_another_keepa_worker_running()

            for name, cmd, log_f in workers:
                script_path = Path(cmd[2])
                if not script_path.exists():
                    continue

                p = procs[name]
                if name in keepa_bound_workers and (gate_active or other_keepa):
                    if p is not None and p.poll() is None:
                        reason = gate_reason if gate_active else other_reason
                        logger.info(f"Pausing {name} to prevent Keepa token bleed ({reason}).")
                        p.terminate()
                        try:
                            p.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            p.kill()
                        procs[name] = None
                    continue

                if p is None or p.poll() is not None:
                    script_name = script_path.name
                    if is_script_running(script_name):
                        continue
                    if p is not None:
                        logger.warning(f"{name} exited with code {p.poll()}. Respawning in 5s...")
                        time.sleep(5)
                    logger.info(f"Starting child worker: {name} -> logging to {log_f.name}")
                    procs[name] = spawn_worker(cmd, log_f)

            time.sleep(30)

        except KeyboardInterrupt:
            logger.info("Terminating all child workers...")
            for p in procs.values():
                if p and p.poll() is None:
                    p.terminate()
            break
        except Exception as e:
            logger.error(f"Supervisor watchdog loop error: {e}")
            time.sleep(10)


if __name__ == "__main__":
    main()
