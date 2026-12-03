#!/usr/bin/env python3
"""
Weekly Catalog Refresh Scheduler & Overnight Automation Bootstrapper.
Runs alongside master_orchestrator.py via:
  python3 -u tools/weekly_catalog_refresh.py & python -u master_orchestrator.py
"""
import json
import logging
import subprocess
import sys
import threading
import time
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WeeklyCatalogRefresh: %(message)s",
)
logger = logging.getLogger("WeeklyCatalogRefresh")

DATA_DIR = Path("/app/data")
TOOLS_DIR = Path("/app/tools")
REPORTS_DIR = DATA_DIR / "reports"
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
STATE_FILE = DATA_DIR / "weekly_catalog_refresh_state.json"
WEEKLY_INTERVAL_SECONDS = 7 * 24 * 3600


def sync_ip_blocklist() -> int:
    """Superset-merge repo and persistent volume IP blocklists (954+ brands)."""
    brands: set[str] = set()
    for path in (
        Path("data/ip_blocklist.json"),
        DATA_DIR / "ip_blocklist.json",
        DATA_DIR / "ip_blacklist.json",
    ):
        if path.exists():
            try:
                items = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(items, list):
                    brands.update(str(b).upper().strip() for b in items if str(b).strip())
            except Exception as exc:
                logger.warning("Could not read %s: %s", path, exc)

    if brands:
        merged = sorted(brands)
        (DATA_DIR / "ip_blocklist.json").write_text(json.dumps(merged, indent=2), encoding="utf-8")
        (DATA_DIR / "ip_blacklist.json").write_text(json.dumps(merged, indent=2), encoding="utf-8")
        logger.info("IP blocklist synchronized: %d brands", len(merged))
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
    """Launch cross-catalog matcher, SP-API restrictions, and Google Sheets sync loops."""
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
                    )
                if cycle % 4 == 0:
                    backlog_script = TOOLS_DIR / "push_full_backlog_to_sheet.py"
                    if backlog_script.exists():
                        subprocess.run(
                            [sys.executable, "-u", str(backlog_script)],
                            stdout=sync_log,
                            stderr=subprocess.STDOUT,
                        )

    threading.Thread(target=_sheet_sync_worker, daemon=True).start()
    logger.info("Started background Google Sheets sync worker (30m verified / 2h backlog)")


def run_weekly_catalog_scripts() -> None:
    """Auto-discover and run scrape_*.py and ingest_*_catalog.py scripts every 7 days."""
    scripts = sorted(
        list(TOOLS_DIR.glob("scrape_*.py")) + list(TOOLS_DIR.glob("ingest_*_catalog.py"))
    )
    if not scripts:
        logger.info("No scrape_*.py or ingest_*_catalog.py scripts found for weekly refresh.")
        return

    for script in scripts:
        logger.info("Running weekly catalog script: %s", script.name)
        try:
            subprocess.run(
                [sys.executable, "-u", str(script)],
                check=False,
                timeout=3600,
            )
        except Exception as exc:
            logger.error("Weekly script %s failed: %s", script.name, exc)

    sync_incoming_catalogs()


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
    logger.info(
        "Weekly Catalog Refresh Scheduler active (auto-discovers scrape_*.py & ingest_*_catalog.py every 7 days)."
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


if __name__ == "__main__":
    main()
