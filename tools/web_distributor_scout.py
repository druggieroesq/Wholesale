#!/usr/bin/env python3
"""
tools/web_distributor_scout.py
------------------------------
Unified Multi-Distributor Web & Reverse-Sourcing Scout (v2.0)
- Bridges Railway environment variables (`SHEET_WEBHOOK_URL`, `ZORO_EMAIL`, `ZORO_PASSWORD`)
  to `WEBHOOK_URL`, `ZORO_USER`, and `ZORO_PASS` for all sub-scouts.
- Promotes any normalized parquet files in `wholesale_catalogs/normalized/` (e.g., Marlo Beauty)
  into `wholesale_catalogs/indexed/` so `auto_cross_catalog_matcher_daemon.py` indexes them.
- Executes Prime National (`scrape_prime_national.py`), Contarmarket (`scrape_contarmarket_deals.py`),
  and Zoro (`zoro_target_scout.py` + `scrape_zoro_deals.py`) on a rotating 4-hour cadence and
  records qualified deals into SQLite `verified_deals`.
"""

import os
import sys
import time
import shutil
import fcntl
import logging
import subprocess
from pathlib import Path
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
LOCK_FILE = Path("/tmp/web_distributor_scout.lock")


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


def run_sub_scout(script_name: str, extra_args: list[str], env: dict, timeout_sec: int = 900) -> None:
    script_path = TOOLS_DIR / script_name
    if not script_path.exists():
        logger.warning(f"Sub-scout not found: {script_name}")
        return

    cmd = [sys.executable, "-u", str(script_path), *extra_args]
    logger.info(f"Launching {script_name} {' '.join(extra_args)}...")
    try:
        res = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout_sec)
        tail = "\n".join((res.stdout or "").splitlines()[-6:])
        if res.returncode == 0:
            logger.info(f"{script_name} finished cleanly.\n{tail}")
        else:
            err_tail = "\n".join((res.stderr or "").splitlines()[-6:])
            logger.warning(f"{script_name} exited with code {res.returncode}:\n{tail}\n{err_tail}")
    except subprocess.TimeoutExpired:
        logger.warning(f"{script_name} reached {timeout_sec}s timeout; moving to next distributor.")
    except Exception as e:
        logger.error(f"Error executing {script_name}: {e}")


def run_scout_cycle() -> None:
    sync_normalized_to_indexed()
    env = build_child_env()

    # 1. Prime National Reverse-Sourcing Finder (Office / JanSan / Paper / Breakroom)
    run_sub_scout("scrape_prime_national.py", [], env, timeout_sec=600)
    time.sleep(5)

    # 2. Contarmarket Catalog + Sitemap/Keepa Finder (South FL Will-Call Hub)
    run_sub_scout("import_contarmarket_catalog.py", [], env, timeout_sec=300)
    run_sub_scout("scrape_contarmarket_deals.py", [], env, timeout_sec=600)
    time.sleep(5)

    # 3. Zoro MRO Authenticated Portal Scanner + Keepa Reverse Finder
    if env.get("ZORO_USER") and env.get("ZORO_PASS"):
        run_sub_scout("zoro_target_scout.py", ["--max-items", "75", "--min-roi", "15.0"], env, timeout_sec=900)
    run_sub_scout("scrape_zoro_deals.py", [], env, timeout_sec=600)


def main() -> None:
    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WebDistributorScout instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info("Unified WebDistributorScout v2.0 ACTIVE (Prime National + Contarmarket + Zoro + Marlo)...")
        while True:
            try:
                run_scout_cycle()
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Scout cycle error: {e}")
            logger.info("Scout cycle complete. Sleeping 14,400s (4 hours) before next sweep...")
            time.sleep(14400)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
