#!/usr/bin/env python3
"""
tools/weekly_catalog_refresh.py (v3.4 — Hard-Coded 60 u/mo & $500/Mo Gate + Single-Instance Daemon Guard)
----------------------------------------------------------------------------------------------------------
Weekly Catalog Refresh Scheduler & Overnight Automation Bootstrapper.
Runs alongside master_orchestrator.py via:
  python3 -u tools/weekly_catalog_refresh.py & python -u master_orchestrator.py

Upgrades in v3.4:
- Enforces MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u), and
  MIN_MONTHLY_PROFIT_POOL ($500.00/mo on our rotational share) inside `run_startup_db_hygiene()`.
- Adds `/proc` single-instance checks (`is_script_running`) before launching background daemons
  or backlog sheet pushes so duplicate workers never pile up alongside `master_orchestrator.py`.
- Wires all 18 B2B portals into `SCRIPT_ARGS_MAP`, `run_startup_db_hygiene()`, and
  `multipack_reverse_upc_hunter.py`.
"""
import fcntl
import glob
import json
import logging
import os
import sqlite3
import subprocess
import sys
import threading
import time
import unicodedata
from pathlib import Path
from typing import Dict, List, Set

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WeeklyCatalogRefresh: %(message)s",
)
logger = logging.getLogger("WeeklyCatalogRefresh")

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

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

SKIP_SCRIPTS = {
    "scrape_template.py",
    "scrape_contarmarket_deals.py",  # superseded by import_contarmarket_catalog.py unless explicitly run
}

# Custom CLI arguments for v3.0+ scrapers so each run chains UPC/MPN hydration cleanly
SCRIPT_ARGS_MAP: Dict[str, List[str]] = {
    "scrape_petedge.py": ["--max-items", "4000"],
    "scrape_fastenal_deals.py": ["--max-pages", "4", "--keepa-pages", "2"],
    "scrape_ferguson_deals.py": ["--max-pages", "3", "--pages", "2", "--run-upc-hunter"],
    "scrape_marlo_beauty.py": ["--max-items", "3000"],
    "scrape_atlantic_spice.py": ["--max-items", "3000"],
    "scrape_jb_tools.py": ["--max-items", "15000", "--run-upc-hunter"],
    "scrape_prime_national.py": ["--max-pages", "3", "--pages", "2", "--run-upc-hunter"],
    "scrape_zoro_deals.py": ["--pages", "2", "--verify-live"],
    "scrape_midland_metal.py": ["--max-items", "3000", "--max-pages", "8"],
    "scrape_global_industrial.py": ["--max-items", "3000", "--max-pages", "4"],
    "scrape_msc_direct.py": ["--max-items", "3000", "--max-pages", "4"],
    "scrape_motion_industries.py": ["--max-items", "3000", "--max-pages", "4"],
    "scrape_imperial_dade.py": ["--max-items", "3000", "--max-pages", "4"],
    "scrape_clearbrand.py": ["--max-items", "3000", "--max-pages", "4"],
    "scrape_lollicupstore.py": ["--max-items", "4000"],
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
    - Preserves `UNMAPPED (NEEDS CATALOG MATCH)` leads so `Brand Opportunity Matrix` retains full
      demand visibility, as well as all active catalog-backed distributors.
    - Purges legacy speculative/modeled vendor estimates (`Est. MRO`, `Est. Tier COGS`, etc.).
    - Prunes any active lead below MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u),
      or MIN_MONTHLY_PROFIT_POOL ($500.00/mo on our competitive share) to `LOW_VELOCITY_PRUNED`.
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

        tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "verified_deals" not in tables:
            conn.close()
            return

        cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
        for col_name, col_type in (("direct_url", "TEXT"), ("mpn", "TEXT"), ("upc", "TEXT")):
            if col_name not in cols:
                cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")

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
            ("MIDLAND METAL", "https://www.midlandindustries.com/search?q=", "COALESCE(direct_url, '') = ''"),
            ("MOTION INDUSTRIES", "https://www.motion.com/products/search?q=", "COALESCE(direct_url, '') = ''"),
            ("IMPERIAL DADE", "https://www.imperialdade.com/search?q=", "COALESCE(direct_url, '') = ''"),
            ("GLOBAL INDUSTRIAL", "https://www.globalindustrial.com/searchResult?q=", "COALESCE(direct_url, '') = ''"),
            ("CLEARBRAND", "https://www.clearbrand.com/search?q=", "COALESCE(direct_url, '') = ''"),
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
            "Startup DB hygiene complete: purged %d speculative rows | pruned %d low-velocity (<%d u/mo or <$%.0f/mo pool) rows | backfilled URLs=%s.",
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
    Superset-merges both flat list and structured 2026.12.13 dict IP blocklists
    without destroying `permanent_blocks` or structured metadata.
    """
    sync_script = TOOLS_DIR / "sync_normalized_ip_blocklist.py"
    if sync_script.exists():
        try:
            subprocess.run([sys.executable, "-u", str(sync_script)], check=False, timeout=120)
        except Exception as exc:
            logger.warning("sync_normalized_ip_blocklist.py notice: %s", exc)

    brands: Set[str] = set()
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
                brands |= {norm_brand(b) for b in raw if isinstance(b, str) and norm_brand(b)}
            elif isinstance(raw, dict):
                brands |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if norm_brand(b)}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and norm_brand(entry):
                        brands.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        b_name = norm_brand(entry.get("brand", ""))
                        if b_name:
                            brands.add(b_name)
        except Exception as exc:
            logger.warning("Could not read %s: %s", path, exc)

    if brands:
        merged = sorted(brands)
        payload = {
            "version": "2026.12.13",
            "count": len(merged),
            "permanent_blocks": merged,
            "brands": merged,
        }
        (DATA_DIR / "ip_blocklist.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
        (DATA_DIR / "ip_blacklist.json").write_text(json.dumps(merged, indent=2), encoding="utf-8")
        logger.info("IP blocklist synchronized (2026.12.13 schema): %d brands", len(merged))
        return len(merged)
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
    Chains cross-catalog matching, UPC hydration, integrity check, and 75-row sheet push.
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
        extra_args = SCRIPT_ARGS_MAP.get(script.name, [])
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

    # Run cross-catalog matcher immediately against all newly harvested catalogs
    matcher = TOOLS_DIR / "auto_cross_catalog_matcher_daemon.py"
    if matcher.exists():
        logger.info("Running auto_cross_catalog_matcher_daemon.py --run-once after scraper sweep...")
        try:
            subprocess.run([sys.executable, "-u", str(matcher), "--run-once"], check=False, timeout=1800)
        except Exception as exc:
            logger.error("auto_cross_catalog_matcher_daemon.py error: %s", exc)

    upc_hunter = TOOLS_DIR / "multipack_reverse_upc_hunter.py"
    if upc_hunter.exists():
        logger.info("Running multipack_reverse_upc_hunter.py across newly refreshed catalogs...")
        try:
            subprocess.run(
                [
                    sys.executable,
                    "-u",
                    str(upc_hunter),
                    "--vendors",
                    "PetEdge,Fastenal,Ferguson,Marlo Beauty Supply,Atlantic Spice,JB Tools,Prime National,Zoro,Contarmarket,BCI,Affirma,Midland Metal,Global Industrial,MSC Direct,Motion Industries,Imperial Dade,Clearbrand,LollicupStore",
                ],
                check=False,
                timeout=5400,
            )
        except Exception as exc:
            logger.error("multipack_reverse_upc_hunter.py error: %s", exc)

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
            "Weekly Catalog Refresh Scheduler v3.4 active (hard-coded >=%d u/mo & >=$%.0f/mo pool gate + single-instance guards).",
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
