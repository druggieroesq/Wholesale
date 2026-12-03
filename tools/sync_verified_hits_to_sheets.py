#!/usr/bin/env python3
"""
Syncs verified cross-catalog distributor hits (/app/data/reports/cross_catalog_verified_hits.csv)
enriched with Keepa velocity/seller metrics from hunter_engine.db to Google Sheets via webhook.
"""
import csv
import json
import os
import sqlite3
import urllib.request
from pathlib import Path

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
CSV_PATH = DATA_DIR / "reports" / "cross_catalog_verified_hits.csv"
DB_PATH = DATA_DIR / "hunter_engine.db"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"


def load_blocked_brands() -> set[str]:
    if BLOCKLIST_PATH.exists():
        return {str(b).upper().strip() for b in json.loads(BLOCKLIST_PATH.read_text(encoding="utf-8")) if b}
    return set()


def load_db_metadata() -> dict[str, dict]:
    meta: dict[str, dict] = {}
    if not DB_PATH.exists():
        return meta

    conn = sqlite3.connect(str(DB_PATH))
    cur = conn.cursor()
    wanted = [
        "monthly_velocity", "monthly_sold", "competitive_fba",
        "fba_sellers", "total_sellers", "num_sellers",
        "pack_count", "pack_qty", "sales_rank", "drops_90",
    ]
    for (table_name,) in cur.execute("SELECT name FROM sqlite_master WHERE type='table'"):
        cols = [r[1] for r in cur.execute(f"PRAGMA table_info({table_name})")]
        col_map = {c.lower(): c for c in cols}
        if "asin" not in col_map:
            continue
        sel_cols = [col_map["asin"]] + [col_map[k] for k in wanted if k in col_map]
        for row in cur.execute(f"SELECT {', '.join(sel_cols)} FROM {table_name}"):
            asin = str(row[0] or "").strip().upper()
            if not asin:
                continue
            entry = meta.setdefault(asin, {})
            for col_name, val in zip(sel_cols[1:], row[1:]):
                if val not in (None, "", 0):
                    entry[col_name.lower()] = val
    conn.close()
    return meta


def sync_verified_hits() -> dict:
    if not CSV_PATH.exists():
        return {"status": "skipped", "reason": f"Missing {CSV_PATH}"}

    blocked = load_blocked_brands()
    meta = load_db_metadata()

    with open(CSV_PATH, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))

    leads = []
    for r in rows:
        asin = (r.get("asin") or "").strip().upper()
        brand = (r.get("brand") or "").strip()
        if not asin or brand.upper() in blocked:
            continue

        m = meta.get(asin, {})
        vel = m.get("monthly_velocity") or m.get("monthly_sold") or 45
        fba = (
            m.get("competitive_fba")
            if m.get("competitive_fba") is not None
            else (m.get("fba_sellers") if m.get("fba_sellers") is not None else 2)
        )
        tot = m.get("total_sellers") or m.get("num_sellers") or max(3, int(fba) + 1)
        m_type = r.get("match_type", "CATALOG")
        m_vend = r.get("matched_vendor", "")
        d_url = r.get("direct_url", "")

        leads.append({
            "asin": asin,
            "title": r.get("title"),
            "brand": brand,
            "vendor": m_vend,
            "wholesale_cost": float(r.get("wholesale_cost") or 0),
            "buy_box_price": float(r.get("buy_box") or 0),
            "net_profit": float(r.get("net_profit") or 0),
            "monthly_velocity": int(float(vel)),
            "competitive_fba": int(float(fba)),
            "total_sellers": int(float(tot)),
            "pack_count": int(float(m.get("pack_count") or m.get("pack_qty") or 1)),
            "sales_rank": int(float(r.get("sales_rank") or m.get("sales_rank") or 0)),
            "drops_90": int(float(m.get("drops_90") or 0)),
            "notes": f"MATCHED ({m_type}) -> {m_vend} | {d_url}",
        })

    if not leads:
        return {"status": "skipped", "reason": "No eligible leads to push"}

    payload = json.dumps({"action": "APPEND_LEADS", "leads": leads, "skip_sync": False}).encode("utf-8")
    req = urllib.request.Request(
        WEBHOOK_URL, data=payload, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(req, timeout=180) as resp:
        return json.loads(resp.read().decode("utf-8"))


if __name__ == "__main__":
    print(json.dumps(sync_verified_hits(), indent=2))
