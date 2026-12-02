#!/usr/bin/env python3
"""
tools/weekly_catalog_refresh.py
-------------------------------
Auto-discovering weekly catalog refresh scheduler:
1. Automatically discovers and runs all `tools/scrape_*.py` and `tools/ingest_*_catalog.py`
   scripts in `tools/` once every 7 days (new scrapers are picked up automatically).
2. Runs post-scrape normalization, cross-catalog matching (`auto_cross_catalog_matcher_daemon.py --once`),
   and 20,000-lead backlog sync (`push_full_backlog_to_sheet.py`).
3. Enforces single-thread BLAS env vars (`OPENBLAS_NUM_THREADS=1`, `OMP_NUM_THREADS=1`) on every child
   process to prevent Railway cgroup thread exhaustion.
"""

import os
import sys
import time
import fcntl
import logging
import subprocess
from pathlib import Path
from typing import List

ROOT_DIR = Path(__file__).resolve().parent.parent
TOOLS_DIR = ROOT_DIR / "tools"
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

STATE_FILE = DATA_DIR / "last_weekly_catalog_sync.txt"
LOCK_FILE_PATH = "/tmp/weekly_catalog_refresh.lock"
WEEK_SECONDS = 7 * 86400
CHECK_INTERVAL_SECONDS = 3600  # Check every hour if 7 days have elapsed

# Exclude helper/template scripts that should never be invoked as standalone scrapers
EXCLUDED_SCRIPTS = {
    "__init__.py",
    "weekly_catalog_refresh.py",
    "reverse_amazon_finder.py",
    "jan11_opportunity_bot.py",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WeeklyCatalogRefresh: %(message)s"
)
logger = logging.getLogger("WeeklyCatalogRefresh")


def acquire_singleton_lock():
    try:
        lock_file = open(LOCK_FILE_PATH, "w")
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return lock_file
    except (IOError, BlockingIOError):
        logger.warning("Another weekly_catalog_refresh.py instance is already running. Exiting.")
        sys.exit(0)


def get_last_run_ts() -> float:
    if not STATE_FILE.exists():
        return 0.0
    try:
        return float(STATE_FILE.read_text(encoding="utf-8").strip())
    except Exception:
        return 0.0


def set_last_run_ts(ts: float) -> None:
    STATE_FILE.write_text(str(int(ts)), encoding="utf-8")


def discover_scraper_commands() -> List[List[str]]:
    """Dynamically finds all scrape_*.py and ingest_*_catalog.py scripts in tools/."""
    discovered: List[Path] = []
    for pattern in ("scrape_*.py", "ingest_*_catalog.py", "ingest_*_catalogs.py"):
        for path in sorted(TOOLS_DIR.glob(pattern)):
            if path.name not in EXCLUDED_SCRIPTS and path not in discovered:
                discovered.append(path)

    commands: List[List[str]] = []
    for script in discovered:
        cmd = [str(script)]
        # Pass --max-items 500 to product-page crawlers that support bounded item limits
        try:
            source_text = script.read_text(encoding="utf-8", errors="ignore")
            if "--max-items" in source_text:
                cmd.extend(["--max-items", "500"])
        except Exception:
            pass
        commands.append(cmd)

    return commands


def build_weekly_pipeline() -> List[List[str]]:
    pipeline = discover_scraper_commands()

    # Post-scrape normalization, Drive catalog sync, cross-catalog matcher, and 20k sheet push
    post_steps = [
        ["tools/catalog_normalizer.py"],
        ["tools/sync_distributor_catalogs.py"],
        ["tools/sync_drive_manufacturer_catalogs.py"],
        ["tools/auto_cross_catalog_matcher_daemon.py", "--once"],
        ["tools/push_full_backlog_to_sheet.py", "--batch-size", "100", "--max-leads", "20000"],
    ]
    for step in post_steps:
        step_path = ROOT_DIR / step[0]
        if step_path.exists():
            pipeline.append([str(step_path)] + step[1:])

    return pipeline


def run_weekly_pipeline() -> None:
    pipeline = build_weekly_pipeline()
    logger.info(f"Starting weekly catalog pipeline ({len(pipeline)} steps discovered)...")

    env = os.environ.copy()
    env["OPENBLAS_NUM_THREADS"] = "1"
    env["OMP_NUM_THREADS"] = "1"
    env["MKL_NUM_THREADS"] = "1"

    for cmd_args in pipeline:
        script_name = Path(cmd_args[0]).name
        full_cmd = [sys.executable, "-u"] + cmd_args
        logger.info(f"Executing: {script_name} {' '.join(cmd_args[1:])}".strip())
        try:
            res = subprocess.run(full_cmd, cwd=str(ROOT_DIR), env=env, timeout=3600)
            logger.info(f"Completed {script_name} (exit={res.returncode})")
        except subprocess.TimeoutExpired:
            logger.warning(f"Timed out after 1h: {script_name}")
        except Exception as exc:
            logger.error(f"Error running {script_name}: {exc}")

    set_last_run_ts(time.time())
    logger.info("Weekly catalog refresh complete. Next run scheduled in 7 days.")


def main() -> None:
    _lock = acquire_singleton_lock()
    logger.info("Weekly Catalog Refresh Scheduler active (auto-discovers scrape_*.py & ingest_*_catalog.py every 7 days).")
    while True:
        now = time.time()
        last_run = get_last_run_ts()
        if (now - last_run) >= WEEK_SECONDS:
            run_weekly_pipeline()
        time.sleep(CHECK_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
