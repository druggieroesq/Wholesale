#!/usr/bin/env python3
"""
tools/ai_distributor_scout.py (v2.3 — Gemini 3.5 Flash-Lite + Word-Boundary Blocklist + Wawak/Weiners)
------------------------------------------------------------------------------------------------------
Uses Gemini (default `gemini-3.5-flash-lite`) to discover South Florida / US wholesale
distributors for profitable unmapped brands in `candidate_cache` and saves leads to
`/app/data/reports/ai_distributor_leads.json`.

Upgrades in v2.3:
- Uses `load_dotenv(ROOT_DIR / ".env", override=False)` so shell overrides are preserved.
- Defaults `GEMINI_SCOUT_MODEL` to `gemini-3.5-flash-lite` with fallback chain:
  `gemini-3.5-flash-lite,gemini-3.1-flash-lite,gemini-flash-lite-latest,gemini-2.5-flash`.
- Omits custom `temperature`/`topP`/`topK` (ignored by Gemini 3.5 Flash-Lite).
- Triggers `/tmp/gemini_quota_cooldown.until` only on HTTP 429 (never on HTTP 404).
- Includes `WAWAK` and `WEINERS LTD` in `BASELINE_EXISTING_DISTRIBUTORS`.
- Uses word-boundary regex IP blocklist matching and ISO-8601 UTC `discovered_at`.
"""

import argparse
import json
import logging
import os
import re
import sqlite3
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] AIDistributorScout: %(message)s",
)
logger = logging.getLogger("AIDistributorScout")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)
OUT_JSON = REPORTS_DIR / "ai_distributor_leads.json"

GEMINI_API_KEY = (
    os.getenv("GEMINI_API_KEY")
    or os.getenv("GOOGLE_API_KEY")
    or ""
).strip()
GEMINI_SCOUT_MODEL = os.getenv("GEMINI_SCOUT_MODEL", os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")).strip()
GEMINI_FALLBACK_MODELS = [
    m.strip()
    for m in os.getenv(
        "GEMINI_FALLBACK_MODELS",
        f"{GEMINI_SCOUT_MODEL},gemini-3.1-flash-lite,gemini-flash-lite-latest,gemini-2.5-flash",
    ).split(",")
    if m.strip()
]
COOLDOWN_FILE = Path("/tmp/gemini_quota_cooldown.until")

BASELINE_EXISTING_DISTRIBUTORS = [
    "GRAINGER",
    "FASTENAL",
    "FERGUSON",
    "MSC DIRECT",
    "MOTION INDUSTRIES",
    "GLOBAL INDUSTRIAL",
    "IMPERIAL DADE",
    "CONTARMARKET",
    "PRIME NATIONAL",
    "BCI",
    "AFFIRMA",
    "CLEARBRAND",
    "EE DISTRIBUTION",
    "FRONTIER CO-OP",
    "ATLANTIC SPICE",
    "JB TOOLS",
    "MARLO BEAUTY SUPPLY",
    "LOLLICUPSTORE",
    "PETEDGE",
    "WAWAK",
    "WEINERS LTD",
]


def _in_gemini_cooldown() -> bool:
    if not COOLDOWN_FILE.exists():
        return False
    try:
        until_ts = float(COOLDOWN_FILE.read_text(encoding="utf-8").strip())
        if time.time() < until_ts:
            mins = int((until_ts - time.time()) // 60) + 1
            logger.info("Gemini quota cooldown active (~%d min left); skipping AI scout.", mins)
            return True
    except Exception:
        pass
    return False


def _set_gemini_cooldown(seconds: int = 3600) -> None:
    try:
        COOLDOWN_FILE.write_text(str(time.time() + seconds), encoding="utf-8")
    except Exception:
        pass


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_brand(b) for b in raw if isinstance(b, str) and b.strip()}
            elif isinstance(raw, dict):
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if isinstance(b, str) and b.strip()}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        b = norm_brand(entry.get("brand", ""))
                        if b:
                            blocked.add(b)
        except Exception:
            pass
    return {b for b in blocked if b}


def is_brand_blocked(brand: Any, blocked: Set[str]) -> bool:
    nb = norm_brand(brand)
    if not nb or nb in blocked:
        return True
    return any(
        len(blk) >= 4 and (nb == blk or re.search(rf"\b{re.escape(blk)}\b", nb))
        for blk in blocked
    )


def call_gemini_scout(target_brands: List[str], max_retries: int = 2) -> List[Dict[str, Any]]:
    if not GEMINI_API_KEY:
        logger.warning("GEMINI_API_KEY not set; skipping AI distributor scout.")
        return []
    if _in_gemini_cooldown():
        return []

    prompt = (
        "You are an Amazon FBA wholesale sourcing strategist in South Florida (Parkland/Coral Springs/Miami/Doral). "
        f"We already work with: {', '.join(BASELINE_EXISTING_DISTRIBUTORS)}. "
        "Do NOT suggest any of those existing distributors, and do NOT suggest Zoro or Midland Metal.\n"
        f"Suggest up to 10 real US or South Florida authorized wholesale distributors that carry these brands: "
        f"{', '.join(target_brands[:25])}.\n"
        "Respond ONLY with valid JSON:\n"
        '{"distributors": [{"name": "Vendor Name", "website": "https://...", "hq_state": "FL", '
        '"categories": ["..."], "brands_carried": ["..."], "reason": "brief"}]}'
    )

    saw_429 = False
    for model_name in dict.fromkeys(GEMINI_FALLBACK_MODELS):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={GEMINI_API_KEY}"
        for attempt in range(1, max_retries + 1):
            try:
                resp = requests.post(
                    url,
                    json={
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {"responseMimeType": "application/json"},
                    },
                    timeout=60,
                )
                if resp.status_code == 200:
                    if COOLDOWN_FILE.exists():
                        COOLDOWN_FILE.unlink(missing_ok=True)
                    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                    return json.loads(text).get("distributors") or []

                if resp.status_code == 429:
                    saw_429 = True
                    retry_after = int(resp.headers.get("Retry-After") or 0)
                    logger.warning(
                        "Gemini 429 on %s (attempt %d/%d, Retry-After=%ss).",
                        model_name, attempt, max_retries, retry_after or "n/a",
                    )
                    if 0 < retry_after <= 90:
                        time.sleep(retry_after)
                        continue
                    break

                if resp.status_code in (404, 503):
                    logger.warning("Gemini HTTP %d on %s; trying next fallback model.", resp.status_code, model_name)
                    break

                logger.warning("Gemini HTTP %d on %s: %s", resp.status_code, model_name, resp.text[:200])
                break
            except Exception as exc:
                logger.warning("Gemini error on %s (attempt %d/%d): %s", model_name, attempt, max_retries, exc)
                time.sleep(3 * attempt)

    if saw_429:
        _set_gemini_cooldown(seconds=3600)
    return []


def run_scout(top_brands: int = 25) -> dict:
    if not os.path.exists(DB_PATH):
        raise FileNotFoundError(f"Database not found at {DB_PATH}")

    blocked = load_blocked_brands()
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")

    rows = conn.execute("""
        SELECT UPPER(TRIM(brand)) AS b, SUM(COALESCE(monthly_sold, 0) * COALESCE(current_bb, 0)) AS rev_score
        FROM candidate_cache
        WHERE TRIM(COALESCE(brand, '')) != ''
          AND COALESCE(current_bb, 0) >= 15.0
          AND COALESCE(monthly_sold, 0) >= 20
        GROUP BY UPPER(TRIM(brand))
        ORDER BY rev_score DESC
        LIMIT 120
    """).fetchall()
    conn.close()

    target_brands = [r["b"] for r in rows if not is_brand_blocked(r["b"], blocked)][:top_brands]
    logger.info("Scouting new distributors for %d non-blocked top brands via %s...", len(target_brands), GEMINI_SCOUT_MODEL)
    leads = call_gemini_scout(target_brands)

    report = {
        "discovered_at": datetime.now(timezone.utc).isoformat(),
        "model": GEMINI_SCOUT_MODEL,
        "target_brands_count": len(target_brands),
        "distributors": leads,
    }
    OUT_JSON.write_text(json.dumps(report, indent=2), encoding="utf-8")
    logger.info("Saved %d distributor leads -> %s", len(leads), OUT_JSON)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AI Distributor Scout (v2.3 — Gemini 3.5 Flash-Lite)")
    parser.add_argument("--top-brands", type=int, default=25, help="Number of top non-blocked brands to scout")
    args = parser.parse_args()
    run_scout(top_brands=args.top_brands)
