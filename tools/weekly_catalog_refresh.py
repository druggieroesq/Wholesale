#!/usr/bin/env python3
"""
tools/weekly_catalog_refresh.py (v3.0 — Fleet Scheduler + Safe Blocklist Merge + V3 Scraper Orchestration)
----------------------------------------------------------------------------------------------------------
Weekly Catalog Refresh Scheduler & Overnight Automation Bootstrapper.
Runs alongside master_orchestrator.py via:
  python3 -u tools/weekly_catalog_refresh.py & python -u master_orchestrator.py
"""
import fcntl
import json
import logging
import os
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

# Custom CLI arguments for v3.0 scrapers so each run chains UPC/MPN hydration cleanly
SCRIPT_ARGS_MAP: Dict[str, List[str]] = {
    "scrape_petedge.py": ["--max-items", "4000", "--run-upc-hunter"],
    "scrape_fastenal_deals.py": ["--max-pages", "4", "--keepa-pages", "2"],
    "scrape_ferguson_deals.py": ["--max-pages", "3", "--pages", "2", "--run-upc-hunter"],
    "scrape_marlo_beauty.py": ["--max-items", "3000"],
    "scrape_atlantic_spice.py": ["--max-items", "3000"],
    "scrape_jb_tools.py": ["--max-items", "15000", "--run-upc-hunter"],
    "scrape_prime_national.py": ["--max-pages", "3", "--pages", "2", "--run-upc-hunter"],
    "scrape_zoro_deals.py": ["--pages", "2", "--verify-live"],
}


def norm_brand(text: str) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    return " ".join(s.split()).strip()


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


def start_background_daemons() -> None:
    """Launch cross-catalog matcher, SP-API restrictions, and safe 40-row Google Sheets sync loops."""
    for d in (REPORTS_DIR, INCOMING_DIR, INDEXED_DIR):
        d.mkdir(parents=True, exist_ok=True)

    sync_ip_blocklist()
    sync_incoming_catalogs()
    apply_defensive_guards()

    matcher = TOOLS_DIR / "auto_cross_catalog_matcher_daemon.py"
    if matcher.exists():
        log_f = open(REPORTS_DIR / "cross_catalog_daemon.log", "a", encoding="utf-8")
        subprocess.Popen(
            [sys.executable, "-u", str(matcher), "--interval", "1800"],
            stdout=log_f,
            stderr=subprocess.STDOUT,
        )
        logger.info("Started auto_cross_catalog_matcher_daemon.py (--interval 1800)")

    restrictions = TOOLS_DIR / "sp_api_restrictions_daemon.py"
    if restrictions.exists():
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
            time.sleep(1800)
            cycle += 1
            sync_ip_blocklist()
            with open(REPORTS_DIR / "sheet_sync.log", "a", encoding="utf-8") as sync_log:
                verified_script = TOOLS_DIR / "sync_verified_hits_to_sheets.py"
                if verified_script.exists():
                    subprocess.run(
                        [sys.executable, "-u", str(verified_script)],
                        stdout=sync_log,
                        stderr=subprocess.STDOUT,
                        check=False,
                    )
                if cycle % 4 == 0:
                    backlog_script = TOOLS_DIR / "push_full_backlog_to_sheet.py"
                    if backlog_script.exists():
                        subprocess.run(
                            [
                                sys.executable,
                                "-u",
                                str(backlog_script),
                                "--batch-size",
                                "40",
                                "--max-modeled",
                                "10500",
                            ],
                            stdout=sync_log,
                            stderr=subprocess.STDOUT,
                            check=False,
                        )

    threading.Thread(target=_sheet_sync_worker, daemon=True).start()
    logger.info("Started background Google Sheets sync worker (30m verified / 2h safe 40-row backlog)")


def run_weekly_catalog_scripts() -> None:
    """Auto-discover and run all active scrape_*.py, ingest_*_catalog.py, and import_*_catalog.py scripts."""
    discovered = sorted(
        list(TOOLS_DIR.glob("scrape_*.py"))
        + list(TOOLS_DIR.glob("ingest_*_catalog.py"))
        + list(TOOLS_DIR.glob("import_*_catalog.py"))
    )
    scripts = [s for s in discovered if s.name not in SKIP_SCRIPTS]
    if not scripts:
        logger.info("No catalog scraper/ingestor scripts found for weekly refresh.")
        return

    for script in scripts:
        extra_args = SCRIPT_ARGS_MAP.get(script.name, [])
        logger.info("Running weekly catalog script: %s %s", script.name, " ".join(extra_args))
        try:
            subprocess.run(
                [sys.executable, "-u", str(script), *extra_args],
                check=False,
                timeout=3600,
            )
        except Exception as exc:
            logger.error("Weekly script %s failed: %s", script.name, exc)

    sync_incoming_catalogs()

    # Run Multipack Reverse UPC Hunter across newly harvested catalogs, then sync backlog in 40-row batches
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
                    "PetEdge,Fastenal,Ferguson,Marlo Beauty Supply,Atlantic Spice,JB Tools,Prime National,Zoro,Contarmarket",
                ],
                check=False,
                timeout=5400,
            )
        except Exception as exc:
            logger.error("multipack_reverse_upc_hunter.py error: %s", exc)

    backlog_script = TOOLS_DIR / "push_full_backlog_to_sheet.py"
    if backlog_script.exists():
        logger.info("Running final 40-row backlog sync to Google Sheets...")
        try:
            subprocess.run(
                [sys.executable, "-u", str(backlog_script), "--batch-size", "40", "--max-modeled", "10500"],
                check=False,
                timeout=3600,
            )
        except Exception as exc:
            logger.error("push_full_backlog_to_sheet.py error: %s", exc)


def should_run_weekly() -> bool:
    if not STATE_FILE.exists():
        return True
    try:
        state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        last_run = float(state.get("last_run_ts", 0))
        return (time.time() - last_run) >= WEEKLY_INTERVAL_SECONDS
    except Exception:
        return True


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
            "Weekly Catalog Refresh Scheduler v3.0 active (auto-discovers scrape_*.py & ingest/import_*_catalog.py every 7 days)."
        )
        start_background_daemons()

        while True:
            if should_run_weekly():
                run_weekly_catalog_scripts()
                STATE_FILE.write_text(
                    json.dumps({"last_run_ts": time.time()}, indent=2),
                    encoding="utf-8",
                )
            time.sleep(3600)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
