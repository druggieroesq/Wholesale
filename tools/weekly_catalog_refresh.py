#!/usr/bin/env python3
"""
tools/weekly_catalog_refresh.py
-------------------------------
Runs all distributor catalog scrapers & ingestors once every 7 days inside the main
Railway container (sharing /app/data/catalogs/ and hunter_engine.db), then runs
auto_cross_catalog_matcher_daemon.py --once to convert unmapped leads immediately.
"""

import os
import sys
import time
import logging
import subprocess
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

STATE_FILE = DATA_DIR / "last_weekly_catalog_sync.txt"
WEEK_SECONDS = 7 * 86400
CHECK_INTERVAL_SECONDS = 3600  # Check every hour if 7 days have elapsed

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WeeklyCatalogRefresh: %(message)s"
)
logger = logging.getLogger("WeeklyCatalogRefresh")

WEEKLY_PIPELINE = [
    ["tools/ingest_eedistribution_catalog.py"],
    ["tools/scrape_jb_tools.py", "--max-items", "500"],
    ["tools/scrape_marlo_beauty.py"],
    ["tools/scrape_atlantic_spice.py"],
    ["tools/ingest_bci_catalog.py"],
    ["tools/sync_distributor_catalogs.py"],
    ["tools/auto_cross_catalog_matcher_daemon.py", "--once"],
    ["tools/push_full_backlog_to_sheet.py", "--batch-size", "100", "--max-leads", "20000"],
]


def get_last_run_ts() -> float:
    if not STATE_FILE.exists():
        return 0.0
    try:
        return float(STATE_FILE.read_text(encoding="utf-8").strip())
    except Exception:
        return 0.0


def set_last_run_ts(ts: float) -> None:
    STATE_FILE.write_text(str(int(ts)), encoding="utf-8")


def run_weekly_pipeline() -> None:
    logger.info("Starting weekly distributor catalog scrape & cross-match cycle...")
    env = os.environ.copy()
    env.setdefault("OPENBLAS_NUM_THREADS", "1")
    env.setdefault("OMP_NUM_THREADS", "1")
    env.setdefault("MKL_NUM_THREADS", "1")

    for cmd_args in WEEKLY_PIPELINE:
        script_path = ROOT_DIR / cmd_args[0]
        if not script_path.exists():
            logger.debug(f"Skipping missing script: {cmd_args[0]}")
            continue

        full_cmd = [sys.executable, "-u", str(script_path)] + cmd_args[1:]
        logger.info(f"Running: {' '.join(cmd_args)}")
        try:
            res = subprocess.run(full_cmd, cwd=str(ROOT_DIR), env=env, timeout=3600)
            logger.info(f"Finished {cmd_args[0]} (exit={res.returncode})")
        except subprocess.TimeoutExpired:
            logger.warning(f"Timed out after 1h: {cmd_args[0]}")
        except Exception as exc:
            logger.error(f"Error running {cmd_args[0]}: {exc}")

    set_last_run_ts(time.time())
    logger.info("Weekly catalog refresh complete. Next run scheduled in 7 days.")


def main() -> None:
    logger.info("Weekly Catalog Refresh Scheduler active (7-day cadence).")
    while True:
        now = time.time()
        last_run = get_last_run_ts()
        if (now - last_run) >= WEEK_SECONDS:
            run_weekly_pipeline()
        time.sleep(CHECK_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
