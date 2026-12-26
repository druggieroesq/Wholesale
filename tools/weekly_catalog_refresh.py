#!/usr/bin/env python3
"""
tools/weekly_catalog_refresh.py (v3.7 — .env Load + Word-Boundary BCI Shield + Finalized Guards + Hunter Lock Check)
----------------------------------------------------------------------------------------------------------------------
Weekly Catalog Refresh Scheduler & Overnight Automation Bootstrapper.
Runs alongside master_orchestrator.py via:
  python3 -u tools/weekly_catalog_refresh.py & python -u master_orchestrator.py

Upgrades in v3.7:
- Loads `.env` at startup via `load_dotenv(ROOT_DIR / ".env", override=False)`.
- Replaces SQL `LIKE '%{brand}%'` substring matching for BCI restrictions with normalized
  word-boundary regex (`\b...\b`) in Python so valid BCI brands are never falsely flagged.
- Protects `FINALIZED` deals inside `run_startup_db_hygiene()` from `BCI_RESTRICTED` and
  `LOW_VELOCITY_PRUNED` updates.
- Guards `multipack_reverse_upc_hunter.py` launch with `is_script_running()` to avoid
  overlapping Keepa runs.
- Preserves v3.6 serialized pipeline, `--skip-pipeline` workers, Wawak/WeinersLtd support,
  Midland parked, 30 u/mo / $2.50 / $100 pool fallbacks, and 2026.12.17 IP blocklist schema.
"""
import fcntl
import glob
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import unicodedata
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WeeklyCatalogRefresh: %(message)s",
)
logger = logging.getLogger("WeeklyCatalogRefresh")

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 30
    MIN_MONTHLY_PROFIT_POOL = 100.00
    MIN_UNIT_NET_PROFIT = 2.50

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

TOOLS_DIR = ROOT_DIR / "tools"
REPORTS_DIR = DATA_DIR / "reports"
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
STATE_FILE = DATA_DIR / "weekly_catalog_refresh_state.json"
SCHEDULER_LOCK = Path("/tmp/weekly_catalog_refresh.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

WEEKLY_INTERVAL_SECONDS = 7 * 24 * 3600

BCI_RESTRICTED_VENDOR_NUMBERS: List[str] = [
    "100510", "100899", "100911", "11800", "11900", "11950", "12000", "12200", "12300", "12335",
    "12400", "1380", "1390", "1400", "1410", "1430", "14400", "1460", "1465", "14700", "14780",
    "15000", "15600", "15750", "15900", "16920", "1700", "17040", "17050", "17060", "1710", "1725",
    "17600", "17800", "17900", "18400", "18600", "19500", "22500", "22520", "22530", "22900", "23100",
    "23500", "23540", "23550", "23560", "23660", "25100", "25230", "25330", "26110", "26130", "27200",
    "27210", "27230", "27240", "27250", "27260", "27270", "27280", "27290", "27295", "27300", "27490",
    "27700", "28400", "28500", "29000", "29610", "30300", "30305", "30320", "30400", "30410", "31000",
    "31100", "31500", "32500", "32600", "32700", "33300", "33500", "3400", "35200", "35320", "35770",
    "35900", "36760", "37110", "3740", "37450", "3800", "38000", "38200", "39200", "400", "40200",
    "41210", "43600", "44300", "44500", "44660", "45200", "45210", "4600", "46500", "46700", "46900",
    "48000", "4900", "49790", "49800", "49850", "52200", "52800", "52810", "53500", "56500", "57170",
    "57180", "604", "61320", "61800", "62000", "63500", "65300", "65400", "66080", "66300", "66400",
    "66500", "66510", "66550", "66800", "66850", "66900", "67000", "67900", "68000", "68620", "68800",
    "6900", "69100", "69500", "69580", "70", "72100", "72110", "72120", "72200", "72320", "72500",
    "72600", "73000", "73600", "74300", "74600", "74900", "75100", "75105", "75600", "75710", "75820",
    "7630", "76800", "78000", "78200", "78480", "79000", "79400", "79480", "80400", "81205", "81700",
    "82010", "82011", "82110", "82400", "82600", "82730", "8300", "8310", "83200", "8350", "83500",
    "8400", "84100", "84120", "85100", "8550", "85900", "86000", "86600", "86720", "87000", "87005",
    "87380", "87400", "89100", "91500", "91600", "91900", "91950", "9200", "9210", "92300", "9300",
    "93000", "93300", "94100", "94200", "9500", "95700", "95800", "95810", "9700",
]

BCI_MISSING_BRANDS: List[Tuple[str, str]] = [
    ("AQUEON", "BCI 3rd-Party Restricted - PO feedback 2026-12-17"),
    ("EARTHBATH", "BCI 3rd-Party Restricted - PO feedback 2026-12-17"),
    ("FOUR PAWS", "BCI 3rd-Party Restricted (parent of WEE-WEE) - PO feedback 2026-12-17"),
    ("FOX FARM", "BCI 3rd-Party Restricted (alias of FOX FARMS) - PO feedback 2026-12-17"),
    ("FOXFARM", "BCI 3rd-Party Restricted (alias of FOX FARMS) - PO feedback 2026-12-17"),
    ("WEE WEE", "BCI 3rd-Party Restricted (alias of WEE-WEE) - PO feedback 2026-12-17"),
    ("WEE-WEE", "BCI 3rd-Party Restricted (parent: Four Paws) - PO feedback 2026-12-17"),
    ("ZYMOX", "BCI 3rd-Party Restricted (parent: Pet King Brands) - PO feedback 2026-12-17"),
]

SKIP_SCRIPTS = {
    "scrape_template.py",
    "scrape_midland_metal.py",       # Parked pending distributor approval
    "scrape_contarmarket_deals.py",  # Superseded by import_contarmarket_catalog.py unless explicitly run
}

# Custom CLI arguments for v3.7+ scrapers (`--skip-pipeline` prevents redundant per-vendor sync storms)
SCRIPT_ARGS_MAP: Dict[str, List[str]] = {
    "scrape_petedge.py": ["--max-items", "4000", "--skip-pipeline"],
    "scrape_fastenal_deals.py": ["--max-pages", "4", "--keepa-pages", "2", "--skip-pipeline"],
    "scrape_ferguson_deals.py": ["--max-pages", "3", "--pages", "2", "--skip-pipeline"],
    "scrape_marlo_beauty.py": ["--max-items", "3000", "--skip-pipeline"],
    "scrape_atlantic_spice.py": ["--max-items", "3000", "--skip-pipeline"],
    "scrape_jb_tools.py": ["--max-items", "15000", "--skip-pipeline"],
    "scrape_prime_national.py": ["--max-pages", "3", "--pages", "2", "--skip-pipeline"],
    "scrape_global_industrial.py": ["--max-items", "3000", "--max-pages", "4", "--skip-pipeline"],
    "scrape_msc_direct.py": ["--max-items", "3000", "--max-pages", "4", "--skip-pipeline"],
    "scrape_motion_industries.py": ["--max-items", "3000", "--max-pages", "4", "--skip-pipeline"],
    "scrape_imperial_dade.py": ["--max-items", "3000", "--max-pages", "4", "--skip-pipeline"],
    "scrape_clearbrand.py": ["--max-items", "3000", "--max-pages", "4", "--skip-pipeline"],
    "scrape_lollicupstore.py": ["--max-items", "4000", "--skip-pipeline"],
    "scrape_wawak.py": ["--max-items", "4000", "--skip-pipeline"],
    "scrape_weinersltd.py": ["--max-items", "4000", "--skip-pipeline"],
    "ingest_frontier_catalog.py": ["--skip-pipeline"],
    "ingest_affirma_catalog.py": ["--skip-pipeline"],
    "ingest_bci_catalog.py": ["--skip-pipeline"],
    "ingest_eedistribution_catalog.py": ["--skip-pipeline"],
}


def is_script_running(script_fragment: str) -> bool:
    """Checks /proc to avoid launching duplicate background daemons or backlog pushes."""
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


def norm_brand(text: str) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    return " ".join(s.split()).strip()


def load_scheduler_state() -> Dict:
    if not STATE_FILE.exists():
        return {"last_run_ts": 0.0, "script_last_runs": {}}
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return {"last_run_ts": 0.0, "script_last_runs": {}}
        data.setdefault("last_run_ts", 0.0)
        data.setdefault("script_last_runs", {})
        return data
    except Exception:
        return {"last_run_ts": 0.0, "script_last_runs": {}}


def save_scheduler_state(state: Dict) -> None:
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning("Could not save scheduler state: %s", exc)


def run_startup_db_hygiene() -> None:
    """
    One-time startup cleanup:
    - Ensures `distributor_restricted_brands` exists and seeds BCI-restricted brand names/aliases.
    - Marks matching active BCI deals as `BCI_RESTRICTED` using word-boundary regex matching
      (never overwriting `FINALIZED` deals), and dead SKUs as `BCI_OOS_DISCONTINUED`.
    - Preserves `UNMAPPED (NEEDS CATALOG MATCH)` leads and all active catalog-backed distributors.
    - Purges legacy speculative/modeled vendor estimates.
    - Prunes any active lead below MIN_MONTHLY_VELOCITY (30 u/mo), MIN_UNIT_NET_PROFIT ($2.50/u),
      or MIN_MONTHLY_PROFIT_POOL ($100.00/mo on our competitive share) to `LOW_VELOCITY_PRUNED`.
    - Backfills direct_url search links across all B2B distributor portals.
    """
    db_file = Path(os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db")))
    if not db_file.exists():
        return
    try:
        conn = sqlite3.connect(str(db_file), timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()

        cur.execute("""
            CREATE TABLE IF NOT EXISTS distributor_restricted_brands (
                vendor TEXT NOT NULL,
                brand TEXT NOT NULL,
                reason TEXT,
                added_at TEXT DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (vendor, brand)
            )
        """)
        bci_seed_rows = [("BCI", b, r) for b, r in BCI_MISSING_BRANDS]
        cur.executemany(
            "INSERT OR IGNORE INTO distributor_restricted_brands (vendor, brand, reason) VALUES (?, ?, ?)",
            bci_seed_rows,
        )

        tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "verified_deals" not in tables:
            conn.commit()
            conn.close()
            return

        cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
        for col_name, col_type in (("direct_url", "TEXT"), ("mpn", "TEXT"), ("upc", "TEXT")):
            if col_name not in cols:
                cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")

        # Word-boundary regex match for BCI restricted brands (never touches FINALIZED rows)
        bci_patterns = [re.compile(rf"\b{re.escape(norm_brand(b))}\b") for _, b, _ in bci_seed_rows if norm_brand(b)]
        bci_rows = cur.execute("""
            SELECT asin, COALESCE(brand, ''), COALESCE(status, ''), COALESCE(notes, '')
            FROM verified_deals
            WHERE UPPER(COALESCE(vendor, '')) = 'BCI'
              AND status != 'BCI_RESTRICTED'
        """).fetchall()
        bci_to_block = []
        for asin, brand_val, status_val, notes_val in bci_rows:
            if "FINALIZED" in str(status_val).upper() or "FINALIZED" in str(notes_val).upper():
                continue
            bn = norm_brand(brand_val)
            if bn and any(pat.search(bn) for pat in bci_patterns):
                bci_to_block.append((asin,))
        bci_blocked_cnt = 0
        if bci_to_block:
            cur.executemany(
                "UPDATE verified_deals SET status = 'BCI_RESTRICTED' WHERE asin = ?",
                bci_to_block,
            )
            bci_blocked_cnt = len(bci_to_block)

        cur.execute("""
            UPDATE verified_deals
            SET status = 'BCI_OOS_DISCONTINUED'
            WHERE UPPER(COALESCE(vendor, '')) = 'BCI'
              AND (asin IN ('B000Z3ODTG') OR UPPER(COALESCE(mpn, '')) IN ('02720', '1PB-470BL12'))
              AND status != 'BCI_OOS_DISCONTINUED'
              AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
        """)
        bci_oos_cnt = cur.rowcount

        cur.execute("""
            DELETE FROM verified_deals
            WHERE UPPER(COALESCE(vendor, '')) = 'SPECULATIVE_NO_VENDOR'
               OR COALESCE(notes, '') LIKE '%Est. MRO%'
               OR COALESCE(notes, '') LIKE '%Est. Tier COGS%'
               OR COALESCE(notes, '') LIKE '%Target Brand:%'
               OR COALESCE(notes, '') LIKE '%TARGET PRIME NATL BUY%'
               OR COALESCE(notes, '') LIKE '%TARGET ZORO BUY%'
               OR COALESCE(notes, '') LIKE '%TARGET FASTENAL BUY%'
               OR COALESCE(notes, '') LIKE '%Candidate Cache Target%'
        """)
        purged = cur.rowcount

        cur.execute("""
            UPDATE verified_deals
            SET status = 'LOW_VELOCITY_PRUNED'
            WHERE status IN ('ACTIVE', 'QUALIFIED', 'READY_TO_BUY', 'READY FOR ORDER')
              AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
              AND (
                  COALESCE(monthly_velocity, 0) < ?
                  OR COALESCE(net_profit, 0) < ?
                  OR (COALESCE(net_profit, 0) * (COALESCE(monthly_velocity, 0) / 3.0)) < ?
              )
        """, (int(MIN_MONTHLY_VELOCITY), float(MIN_UNIT_NET_PROFIT), float(MIN_MONTHLY_PROFIT_POOL)))
        pruned_low_vel = cur.rowcount

        url_backfills = [
            ("BCI", "https://www.bcidist.com/search?q=", "COALESCE(direct_url, '') = '' OR direct_url LIKE '%bci-distributors.com%'"),
            ("MSC DIRECT", "https://www.mscdirect.com/browse/tn?searchterm=", "COALESCE(direct_url, '') = ''"),
            ("MOTION INDUSTRIES", "https://www.motion.com/products/search?q=", "COALESCE(direct_url, '') = ''"),
            ("IMPERIAL DADE", "https://www.imperialdade.com/search?q=", "COALESCE(direct_url, '') = ''"),
            ("GLOBAL INDUSTRIAL", "https://www.globalindustrial.com/searchResult?q=", "COALESCE(direct_url, '') = ''"),
            ("CLEARBRAND", "https://www.clearbranddistribution.com/product?asin=", "COALESCE(direct_url, '') = ''"),
            ("LOLLICUPSTORE", "https://lollicupstore.com/search?q=", "COALESCE(direct_url, '') = ''"),
        ]
        updated_counts: Dict[str, int] = {}
        for vendor_name, base_search, where_clause in url_backfills:
            cur.execute(f"""
                UPDATE verified_deals
                SET direct_url = '{base_search}' || COALESCE(NULLIF(mpn, ''), NULLIF(upc, ''), asin)
                WHERE UPPER(COALESCE(vendor, '')) = ?
                  AND ({where_clause})
            """, (vendor_name,))
            updated_counts[vendor_name] = cur.rowcount

        conn.commit()
        conn.close()
        logger.info(
            "Startup DB hygiene complete: BCI blocked=%d | BCI OOS=%d | purged %d speculative rows | "
            "pruned %d low-velocity (<%d u/mo or <$%.0f/mo pool) rows | backfilled URLs=%s.",
            bci_blocked_cnt,
            bci_oos_cnt,
            purged,
            pruned_low_vel,
            int(MIN_MONTHLY_VELOCITY),
            float(MIN_MONTHLY_PROFIT_POOL),
            updated_counts,
        )
    except Exception as exc:
        logger.warning("Startup DB hygiene notice: %s", exc)


def run_match_integrity_verifier(log_fh=None) -> None:
    """Run SP-API + volume/weight/pack mismatch verifier before pushing leads to Google Sheets."""
    integrity_script = TOOLS_DIR / "verify_catalog_match_integrity.py"
    if not integrity_script.exists() or is_script_running("verify_catalog_match_integrity.py"):
        return
    try:
        subprocess.run(
            [sys.executable, "-u", str(integrity_script)],
            stdout=log_fh,
            stderr=subprocess.STDOUT if log_fh else None,
            check=False,
            timeout=900,
        )
    except Exception as exc:
        logger.warning("verify_catalog_match_integrity.py notice: %s", exc)


def sync_ip_blocklist() -> int:
    """
    Superset-merges both flat list and structured 2026.12.17 dict IP blocklists
    WITHOUT overwriting `bci_restricted_vendor_numbers`, `reason`, or `status`.
    """
    sync_script = TOOLS_DIR / "sync_normalized_ip_blocklist.py"
    if sync_script.exists():
        try:
            subprocess.run([sys.executable, "-u", str(sync_script)], check=False, timeout=120)
        except Exception as exc:
            logger.warning("sync_normalized_ip_blocklist.py notice: %s", exc)

    vendor_numbers: Set[str] = set(BCI_RESTRICTED_VENDOR_NUMBERS)
    brands_by_name: Dict[str, Dict[str, Any]] = {}
    matching_mode = "EXACT_NORMALIZED_BRAND_FIELD"

    for path in (
        ROOT_DIR / "data" / "ip_blocklist.json",
        DATA_DIR / "ip_blocklist.json",
        DATA_DIR / "ip_blacklist.json",
    ):
        if not path.exists():
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                for entry in raw:
                    if isinstance(entry, dict) and entry.get("brand"):
                        b = norm_brand(entry["brand"])
                        if b:
                            brands_by_name.setdefault(b, {**entry, "brand": b})
                    elif isinstance(entry, str) and norm_brand(entry):
                        b = norm_brand(entry)
                        brands_by_name.setdefault(
                            b,
                            {"brand": b, "reason": "IP Blocklist", "status": "PERMANENT_BLOCK"},
                        )
            elif isinstance(raw, dict):
                if raw.get("matching_mode"):
                    matching_mode = str(raw["matching_mode"])
                vendor_numbers.update(
                    str(v).strip() for v in raw.get("bci_restricted_vendor_numbers", []) if v
                )
                for b_str in raw.get("permanent_blocks", []):
                    if isinstance(b_str, str) and norm_brand(b_str):
                        b = norm_brand(b_str)
                        brands_by_name.setdefault(
                            b,
                            {"brand": b, "reason": "IP Blocklist", "status": "PERMANENT_BLOCK"},
                        )
                for entry in raw.get("brands", []):
                    if isinstance(entry, dict) and entry.get("brand"):
                        b = norm_brand(entry["brand"])
                        if b:
                            existing = brands_by_name.get(b)
                            if not existing or existing.get("reason") == "IP Blocklist":
                                brands_by_name[b] = {
                                    "brand": b,
                                    "reason": str(entry.get("reason", "IP Blocklist")),
                                    "status": str(entry.get("status", "PERMANENT_BLOCK")),
                                }
                    elif isinstance(entry, str) and norm_brand(entry):
                        b = norm_brand(entry)
                        brands_by_name.setdefault(
                            b,
                            {"brand": b, "reason": "IP Blocklist", "status": "PERMANENT_BLOCK"},
                        )
        except Exception as exc:
            logger.warning("Could not read %s: %s", path, exc)

    for b_name, reason in BCI_MISSING_BRANDS:
        if b_name not in brands_by_name:
            brands_by_name[b_name] = {
                "brand": b_name,
                "reason": reason,
                "status": "PERMANENT_BLOCK",
            }

    if brands_by_name:
        payload = {
            "version": "2026.12.17",
            "matching_mode": matching_mode,
            "bci_restricted_vendor_numbers": sorted(vendor_numbers),
            "brands": [brands_by_name[k] for k in sorted(brands_by_name.keys())],
        }
        (DATA_DIR / "ip_blocklist.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")

        flat_perm = sorted(
            k for k, v in brands_by_name.items()
            if isinstance(v, dict) and v.get("status", "PERMANENT_BLOCK") == "PERMANENT_BLOCK"
        )
        (DATA_DIR / "ip_blacklist.json").write_text(json.dumps(flat_perm, indent=2), encoding="utf-8")
        logger.info(
            "IP blocklist synchronized (2026.12.17 dict schema): %d brands (%d PERMANENT_BLOCK) | %d BCI vendor IDs",
            len(brands_by_name),
            len(flat_perm),
            len(vendor_numbers),
        )
        return len(brands_by_name)
    return 0


def sync_incoming_catalogs() -> int:
    """Copy updated wholesale CSVs from incoming/ into indexed/."""
    copied = 0
    for csv_file in INCOMING_DIR.glob("*.csv"):
        target = INDEXED_DIR / csv_file.name
        if not target.exists() or csv_file.stat().st_mtime > target.stat().st_mtime:
            target.write_bytes(csv_file.read_bytes())
            copied += 1
    if copied:
        logger.info("Synced %d updated catalog CSVs into indexed/", copied)
    return copied


def apply_defensive_guards() -> None:
    """Ensure typing.Optional and unlocked_at schema guards exist before launching daemons."""
    matcher = TOOLS_DIR / "auto_cross_catalog_matcher_daemon.py"
    if matcher.exists():
        txt = matcher.read_text(encoding="utf-8")
        if "Optional" not in txt:
            matcher.write_text("from typing import Optional\n" + txt, encoding="utf-8")

    restrictions = TOOLS_DIR / "sp_api_restrictions_daemon.py"
    if restrictions.exists():
        txt = restrictions.read_text(encoding="utf-8")
        old = 'prev["unlocked_at"] if prev else 0'
        new = '(prev["unlocked_at"] if (prev and "unlocked_at" in prev.keys() and prev["unlocked_at"]) else 0)'
        if old in txt:
            restrictions.write_text(txt.replace(old, new), encoding="utf-8")


def discover_catalog_scripts() -> List[Path]:
    discovered = sorted(
        list(TOOLS_DIR.glob("scrape_*.py"))
        + list(TOOLS_DIR.glob("ingest_*_catalog.py"))
        + list(TOOLS_DIR.glob("import_*_catalog.py"))
    )
    return [s for s in discovered if s.name not in SKIP_SCRIPTS]


def start_background_daemons() -> None:
    """Launch cross-catalog matcher, SP-API restrictions, and immediate + periodic 75-row Google Sheets sync loops."""
    for d in (REPORTS_DIR, INCOMING_DIR, INDEXED_DIR):
        d.mkdir(parents=True, exist_ok=True)

    run_startup_db_hygiene()
    sync_ip_blocklist()
    sync_incoming_catalogs()
    apply_defensive_guards()

    matcher = TOOLS_DIR / "auto_cross_catalog_matcher_daemon.py"
    if matcher.exists() and not is_script_running("auto_cross_catalog_matcher_daemon.py"):
        log_f = open(REPORTS_DIR / "cross_catalog_daemon.log", "a", encoding="utf-8")
        subprocess.Popen(
            [sys.executable, "-u", str(matcher), "--interval", "1800"],
            stdout=log_f,
            stderr=subprocess.STDOUT,
        )
        logger.info("Started auto_cross_catalog_matcher_daemon.py (--interval 1800)")

    restrictions = TOOLS_DIR / "sp_api_restrictions_daemon.py"
    if restrictions.exists() and not is_script_running("sp_api_restrictions_daemon.py"):
        log_f = open(REPORTS_DIR / "sp_api_restrictions.log", "a", encoding="utf-8")
        subprocess.Popen(
            [sys.executable, "-u", str(restrictions), "--loop", "--max-brands", "100"],
            stdout=log_f,
            stderr=subprocess.STDOUT,
        )
        logger.info("Started sp_api_restrictions_daemon.py (--loop --max-brands 100)")

    def _sheet_sync_worker() -> None:
        cycle = 0
        while True:
            sync_ip_blocklist()
            with open(REPORTS_DIR / "sheet_sync.log", "a", encoding="utf-8") as sync_log:
                run_match_integrity_verifier(log_fh=sync_log)

                verified_script = TOOLS_DIR / "sync_verified_hits_to_sheets.py"
                if verified_script.exists() and not is_script_running("sync_verified_hits_to_sheets.py"):
                    subprocess.run(
                        [sys.executable, "-u", str(verified_script)],
                        stdout=sync_log,
                        stderr=subprocess.STDOUT,
                        check=False,
                    )

                if cycle % 4 == 0:
                    backlog_script = TOOLS_DIR / "push_full_backlog_to_sheet.py"
                    if backlog_script.exists() and not is_script_running("push_full_backlog_to_sheet.py"):
                        subprocess.run(
                            [
                                sys.executable,
                                "-u",
                                str(backlog_script),
                                "--batch-size",
                                "75",
                                "--max-modeled",
                                "10500",
                            ],
                            stdout=sync_log,
                            stderr=subprocess.STDOUT,
                            check=False,
                        )
            cycle += 1
            time.sleep(1800)

    threading.Thread(target=_sheet_sync_worker, daemon=True).start()
    logger.info("Started background Google Sheets sync worker (immediate boot sync + 30m verified / 2h 75-row backlog)")


def run_due_catalog_scripts() -> None:
    """
    Runs any scraper/ingestor script that has never run yet OR whose last run was >= 7 days ago.
    Passes `--skip-pipeline` to workers, then chains ONE clean serialized pipeline:
    SP-API UPC Matcher -> Cross-Catalog Matcher -> UPC Hunter -> Integrity Check -> 75-row Sheet Push.
    """
    scripts = discover_catalog_scripts()
    if not scripts:
        logger.info("No catalog scraper/ingestor scripts found.")
        return

    state = load_scheduler_state()
    script_runs: Dict[str, float] = state.get("script_last_runs", {})
    now_ts = time.time()

    due_scripts = [
        s for s in scripts
        if (now_ts - float(script_runs.get(s.name, 0.0))) >= WEEKLY_INTERVAL_SECONDS
    ]
    if not due_scripts:
        return

    logger.info("Executing %d due catalog scripts: %s", len(due_scripts), [s.name for s in due_scripts])
    for script in due_scripts:
        extra_args = SCRIPT_ARGS_MAP.get(script.name, ["--skip-pipeline"])
        logger.info("Running catalog script: %s %s", script.name, " ".join(extra_args))
        try:
            subprocess.run(
                [sys.executable, "-u", str(script), *extra_args],
                check=False,
                timeout=3600,
            )
            script_runs[script.name] = time.time()
            state["script_last_runs"] = script_runs
            save_scheduler_state(state)
        except Exception as exc:
            logger.error("Catalog script %s failed: %s", script.name, exc)

    sync_incoming_catalogs()

    # 1. Universal SP-API UPC batch matcher across all queued UPC rows
    spapi_matcher = TOOLS_DIR / "spapi_upc_matcher.py"
    if spapi_matcher.exists() and not is_script_running("spapi_upc_matcher.py"):
        logger.info("Running spapi_upc_matcher.py --max-rows 15000 after scraper sweep...")
        try:
            subprocess.run(
                [sys.executable, "-u", str(spapi_matcher), "--max-rows", "15000"],
                check=False,
                timeout=1800,
            )
        except Exception as exc:
            logger.error("spapi_upc_matcher.py error: %s", exc)

    # 2. Cross-catalog matcher immediately against all newly harvested catalogs
    matcher = TOOLS_DIR / "auto_cross_catalog_matcher_daemon.py"
    if matcher.exists():
        logger.info("Running auto_cross_catalog_matcher_daemon.py --run-once after scraper sweep...")
        try:
            subprocess.run([sys.executable, "-u", str(matcher), "--run-once"], check=False, timeout=1800)
        except Exception as exc:
            logger.error("auto_cross_catalog_matcher_daemon.py error: %s", exc)

    # 3. Multipack reverse UPC hunter
    upc_hunter = TOOLS_DIR / "multipack_reverse_upc_hunter.py"
    if upc_hunter.exists() and not is_script_running("multipack_reverse_upc_hunter.py"):
        logger.info("Running multipack_reverse_upc_hunter.py across newly refreshed catalogs...")
        try:
            subprocess.run(
                [
                    sys.executable,
                    "-u",
                    str(upc_hunter),
                    "--vendors",
                    "PetEdge,Fastenal,Ferguson,Marlo Beauty Supply,Atlantic Spice,JB Tools,Prime National,Contarmarket,BCI,Affirma,Frontier Co-op,EE Distribution,Global Industrial,MSC Direct,Motion Industries,Imperial Dade,Clearbrand,LollicupStore,Wawak,WeinersLtd",
                ],
                check=False,
                timeout=5400,
            )
        except Exception as exc:
            logger.error("multipack_reverse_upc_hunter.py error: %s", exc)

    # 4. Integrity check + 5. Sheet push
    run_match_integrity_verifier()

    backlog_script = TOOLS_DIR / "push_full_backlog_to_sheet.py"
    if backlog_script.exists() and not is_script_running("push_full_backlog_to_sheet.py"):
        logger.info("Running final 75-row backlog sync to Google Sheets...")
        try:
            subprocess.run(
                [sys.executable, "-u", str(backlog_script), "--batch-size", "75", "--max-modeled", "10500"],
                check=False,
                timeout=3600,
            )
        except Exception as exc:
            logger.error("push_full_backlog_to_sheet.py error: %s", exc)

    state["last_run_ts"] = time.time()
    save_scheduler_state(state)


def main() -> None:
    lock_fp = open(SCHEDULER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WeeklyCatalogRefresh scheduler is already running; exiting.")
        lock_fp.close()
        return

    try:
        logger.info(
            "Weekly Catalog Refresh Scheduler v3.7 active (2026.12.17 dict schema + BCI shield + "
            ">=%.0f u/mo & >=$%.0f/mo pool gate + Wawak/WeinersLtd + --skip-pipeline workers).",
            int(MIN_MONTHLY_VELOCITY),
            float(MIN_MONTHLY_PROFIT_POOL),
        )
        start_background_daemons()

        while True:
            run_due_catalog_scripts()
            time.sleep(1800)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
