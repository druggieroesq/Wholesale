#!/usr/bin/env python3
"""
tools/web_distributor_scout.py
------------------------------
Unified Multi-Distributor Web & Reverse-Sourcing Scout (v2.1 — Immediate Initial Index + Weekly Cadence)
- Bridges Railway environment variables (`SHEET_WEBHOOK_URL`, `ZORO_EMAIL`, `ZORO_PASSWORD`)
  to `WEBHOOK_URL`, `ZORO_USER`, and `ZORO_PASS` for all sub-scouts.
- Promotes any normalized parquet files in `wholesale_catalogs/normalized/` (e.g., Marlo Beauty)
  into `wholesale_catalogs/indexed/` so `auto_cross_catalog_matcher_daemon.py` indexes them.
- Runs immediately on first boot (or whenever `--force` is passed) so Prime National,
  Contarmarket, and Zoro are indexed at least once right away, then enforces a 7-day
  (`604,800s`) weekly schedule persisted in `/app/data/reports/web_scout_last_run.json`.
"""

import os
import sys
import json
import time
import shutil
import fcntl
import logging
import argparse
import subprocess
from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WebDistributorScout: %(message)s"
)
logger = logging.getLogger("WebDistributorScout")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

TOOLS_DIR = ROOT_DIR / "tools"
NORMALIZED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "normalized"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)

STATE_FILE = REPORTS_DIR / "web_scout_last_run.json"
LOCK_FILE = Path("/tmp/web_distributor_scout.lock")
WEEKLY_INTERVAL_SEC = 7 * 86400  # 604,800 seconds (once weekly)


def build_child_env() -> dict:
    env = os.environ.copy()
    webhook = (
        env.get("SHEET_WEBHOOK_URL")
        or env.get("BUY_LIST_WEBHOOK_URL")
        or "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
    )
    env["WEBHOOK_URL"] = webhook
    env["SHEET_WEBHOOK_URL"] = webhook
    env["BUY_LIST_WEBHOOK_URL"] = webhook

    if env.get("ZORO_EMAIL") and not env.get("ZORO_USER"):
        env["ZORO_USER"] = env["ZORO_EMAIL"]
    if env.get("ZORO_PASSWORD") and not env.get("ZORO_PASS"):
        env["ZORO_PASS"] = env["ZORO_PASSWORD"]
    return env


def sync_normalized_to_indexed() -> None:
    if not NORMALIZED_DIR.exists():
        return
    INDEXED_DIR.mkdir(parents=True, exist_ok=True)
    for pf in NORMALIZED_DIR.glob("*.parquet"):
        target_name = pf.name.replace("_catalog.parquet", "_normalized.parquet")
        if not target_name.endswith("_normalized.parquet"):
            target_name = f"{pf.stem}_normalized.parquet"
        dest = INDEXED_DIR / target_name
        if not dest.exists() or pf.stat().st_mtime > dest.stat().st_mtime:
            shutil.copy2(pf, dest)
            logger.info(f"Promoted {pf.name} -> {dest.name} for cross-catalog matching.")


def get_seconds_until_next_run() -> int:
    if not STATE_FILE.exists():
        return 0
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        last_ts = float(data.get("last_completed_epoch", 0))
        elapsed = time.time() - last_ts
        if elapsed >= WEEKLY_INTERVAL_SEC:
            return 0
        return int(WEEKLY_INTERVAL_SEC - elapsed)
    except Exception:
        return 0


def save_completion_state(results: dict) -> None:
    now_epoch = time.time()
    payload = {
        "last_completed_epoch": now_epoch,
        "last_completed_utc": datetime.now(timezone.utc).isoformat(),
        "next_scheduled_utc": datetime.fromtimestamp(now_epoch + WEEKLY_INTERVAL_SEC, tz=timezone.utc).isoformat(),
        "sub_scouts": results,
    }
    STATE_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def run_sub_scout(script_name: str, extra_args: list[str], env: dict, timeout_sec: int = 900) -> str:
    script_path = TOOLS_DIR / script_name
    if not script_path.exists():
        logger.warning(f"Sub-scout not found: {script_name}")
        return "missing"

    cmd = [sys.executable, "-u", str(script_path), *extra_args]
    logger.info(f"Launching {script_name} {' '.join(extra_args)}...")
    try:
        res = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout_sec)
        tail = "\n".join((res.stdout or "").splitlines()[-6:])
        if res.returncode == 0:
            logger.info(f"{script_name} finished cleanly.\n{tail}")
            return "ok"
        err_tail = "\n".join((res.stderr or "").splitlines()[-6:])
        logger.warning(f"{script_name} exited with code {res.returncode}:\n{tail}\n{err_tail}")
        return f"exit_{res.returncode}"
    except subprocess.TimeoutExpired:
        logger.warning(f"{script_name} reached {timeout_sec}s timeout; moving to next distributor.")
        return "timeout"
    except Exception as e:
        logger.error(f"Error executing {script_name}: {e}")
        return f"error: {e}"


def run_scout_cycle() -> None:
    sync_normalized_to_indexed()
    env = build_child_env()
    results = {}

    # 1. Prime National Reverse-Sourcing Finder (Office / JanSan / Paper / Breakroom)
    results["prime_national"] = run_sub_scout("scrape_prime_national.py", [], env, timeout_sec=600)
    time.sleep(5)

    # 2. Contarmarket Catalog + Sitemap/Keepa Finder (South FL Will-Call Hub)
    results["contarmarket_catalog"] = run_sub_scout("import_contarmarket_catalog.py", [], env, timeout_sec=300)
    results["contarmarket_web"] = run_sub_scout("scrape_contarmarket_deals.py", [], env, timeout_sec=600)
    time.sleep(5)

    # 3. Zoro MRO Authenticated Portal Scanner + Keepa Reverse Finder
    if env.get("ZORO_USER") and env.get("ZORO_PASS"):
        results["zoro_portal"] = run_sub_scout("zoro_target_scout.py", ["--max-items", "75", "--min-roi", "15.0"], env, timeout_sec=900)
    results["zoro_keepa"] = run_sub_scout("scrape_zoro_deals.py", [], env, timeout_sec=600)

    save_completion_state(results)
    logger.info(f"Initial/Weekly multi-distributor index complete. Next run in 7 days. Summary: {results}")


def main(force: bool = False) -> None:
    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WebDistributorScout instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info("Unified WebDistributorScout v2.1 ACTIVE (Immediate First Index + Weekly Cadence)...")
        while True:
            wait_sec = 0 if force else get_seconds_until_next_run()
            force = False
            if wait_sec > 0:
                logger.info(f"Weekly sweep already completed; sleeping {wait_sec:,}s (~{wait_sec / 86400:.1f} days) until next weekly run.")
                time.sleep(min(wait_sec, 86400))
                continue

            try:
                run_scout_cycle()
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Scout cycle error: {e}")
                time.sleep(300)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Unified Multi-Distributor Web & Reverse-Sourcing Scout")
    parser.add_argument("--force", action="store_true", help="Force an immediate run regardless of weekly timer")
    args = parser.parse_args()
    main(force=args.force)
