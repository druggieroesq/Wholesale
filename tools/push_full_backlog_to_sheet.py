#!/usr/bin/env python3
"""
Pushes the full eligible backlog and verified distributor matches from hunter_engine.db
to Google Sheets via the Apps Script webhook, strictly enforcing the 954-brand IP blocklist
and mapping distributor/wholesale columns cleanly.
"""
import csv
import json
import os
import re
import sqlite3
import time
import urllib.request
from pathlib import Path

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
DB_PATH = DATA_DIR / "hunter_engine.db"
VERIFIED_CSV = DATA_DIR / "reports" / "cross_catalog_verified_hits.csv"
BATCH_SIZE = int(os.getenv("SHEET_PUSH_BATCH_SIZE", "250"))


def load_blocked_brands() -> tuple[set[str], list[re.Pattern]]:
    candidates = [
        DATA_DIR / "ip_blocklist.json",
        Path("/app/data/ip_blocklist.json"),
        Path("data/ip_blocklist.json"),
    ]
    raw: set[str] = set()
    for path in candidates:
        if path.exists():
            try:
                items = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(items, list):
                    raw.update(str(b).upper().strip() for b in items if str(b).strip())
            except Exception:
                pass

    # Compile word-boundary regexes for multi-character brand tokens to catch embedded IP in titles
    patterns: list[re.Pattern] = []
    for b in sorted(raw):
        if len(b) >= 4:
            patterns.append(re.compile(rf"(?<![A-Z0-9]){re.escape(b)}(?![A-Z0-9])"))
    return raw, patterns


def is_blocked(brand: str, title: str, blocked_set: set[str], patterns: list[re.Pattern]) -> bool:
    b_norm = re.sub(r"\s+", " ", (brand or "").upper().strip())
    if not b_norm or b_norm in blocked_set or b_norm in {"GENERIC", "UNKNOWN", "N/A", "NONE"}:
        return True

    t_norm = re.sub(r"\s+", " ", (title or "").upper().strip())
    for pat in patterns:
        if pat.search(b_norm) or (t_norm and pat.search(t_norm)):
            return True
    return False


def load_verified_hits() -> dict[str, dict]:
    hits: dict[str, dict] = {}
    if not VERIFIED_CSV.exists():
        return hits

    with open(VERIFIED_CSV, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            asin = (r.get("asin") or "").strip().upper()
            if not asin:
                continue
            hits[asin] = {
                "vendor": (r.get("matched_vendor") or "").strip(),
                "wholesale_cost": float(r.get("wholesale_cost") or 0),
                "buy_box_price": float(r.get("buy_box") or 0),
                "net_profit": float(r.get("net_profit") or 0),
                "sales_rank": int(float(r.get("sales_rank") or 0)),
                "match_type": (r.get("match_type") or "CATALOG").strip(),
                "direct_url": (r.get("direct_url") or "").strip(),
            }
    return hits


def fetch_eligible_leads(
    blocked_set: set[str],
    patterns: list[re.Pattern],
    verified_hits: dict[str, dict],
) -> list[dict]:
    if not DB_PATH.exists():
        print(f"[SheetPush] Database not found at {DB_PATH}", flush=True)
        return []

    conn = sqlite3.connect(str(DB_PATH))
    cur = conn.cursor()
    tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")]

    preferred_tables = [
        t for t in ("verified_deals", "sourcing_backlog", "keepa_candidates", "asin_candidates")
        if t in tables
    ] + [t for t in tables if t not in {"verified_deals", "sourcing_backlog", "keepa_candidates", "asin_candidates", "sqlite_sequence"}]

    by_asin: dict[str, dict] = {}
    col_aliases = {
        "asin": ["asin"],
        "title": ["title", "product_title"],
        "brand": ["brand", "manufacturer"],
        "vendor": ["vendor", "matched_vendor", "supplier", "distributor"],
        "wholesale_cost": ["wholesale_cost", "unit_cost", "promo_unit_cost", "buy_cost", "cost"],
        "buy_box_price": ["buy_box_price", "buy_box", "current_bb", "effective_bb", "amazon_price"],
        "net_profit": ["net_profit", "profit"],
        "monthly_velocity": ["monthly_velocity", "monthly_sold", "est_monthly_sales", "monthly_units"],
        "competitive_fba": ["competitive_fba", "fba_sellers", "fba_count"],
        "total_sellers": ["total_sellers", "num_sellers", "offer_count"],
        "pack_count": ["pack_count", "pack_qty", "bundle_qty"],
        "sales_rank": ["sales_rank", "rank", "bsr"],
        "drops_90": ["drops_90", "sales_rank_drops_90"],
        "notes": ["notes", "match_notes"],
    }

    for table in preferred_tables:
        cols = [r[1] for r in cur.execute(f"PRAGMA table_info({table})")]
        lower_map = {c.lower(): c for c in cols}
        if "asin" not in lower_map:
            continue

        selected: dict[str, str] = {}
        for canonical, aliases in col_aliases.items():
            for alias in aliases:
                if alias in lower_map:
                    selected[canonical] = lower_map[alias]
                    break

        sql_cols = list(selected.values())
        canon_keys = list(selected.keys())
        for row in cur.execute(f"SELECT {', '.join(sql_cols)} FROM {table}"):
            rec = dict(zip(canon_keys, row))
            asin = str(rec.get("asin") or "").strip().upper()
            if not asin:
                continue

            existing = by_asin.setdefault(asin, {"asin": asin})
            for k, val in rec.items():
                if k == "asin" or val in (None, "", 0, 0.0):
                    continue
                if k not in existing or existing[k] in (None, "", 0, 0.0):
                    existing[k] = val

    conn.close()

    cleaned: list[dict] = []
    blocked_count = 0

    for asin, item in by_asin.items():
        brand = str(item.get("brand") or "").strip()
        title = str(item.get("title") or "").strip()

        if is_blocked(brand, title, blocked_set, patterns):
            blocked_count += 1
            continue

        # Overlay verified cross-catalog distributor match if available
        hit = verified_hits.get(asin)
        vendor = (hit["vendor"] if hit and hit.get("vendor") else str(item.get("vendor") or "")).strip()
        wholesale_cost = float((hit["wholesale_cost"] if hit and hit.get("wholesale_cost") else item.get("wholesale_cost")) or 0)
        buy_box = float((hit["buy_box_price"] if hit and hit.get("buy_box_price") else item.get("buy_box_price")) or 0)
        net_profit = float((hit["net_profit"] if hit and hit.get("net_profit") else item.get("net_profit")) or 0)

        if buy_box <= 0:
            continue

        vel = int(float(item.get("monthly_velocity") or 30))
        fba = int(float(item.get("competitive_fba") if item.get("competitive_fba") is not None else 2))
        tot = int(float(item.get("total_sellers") or max(3, fba + 1)))
        pack_count = max(1, int(float(item.get("pack_count") or 1)))
        sales_rank = int(float((hit["sales_rank"] if hit and hit.get("sales_rank") else item.get("sales_rank")) or 0))
        drops_90 = int(float(item.get("drops_90") or 0))

        notes = str(item.get("notes") or "").strip()
        if hit and vendor:
            notes = f"MATCHED ({hit['match_type']}) -> {vendor} | {hit['direct_url']}"

        cleaned.append({
            "asin": asin,
            "title": title,
            "brand": brand,
            "vendor": vendor,
            "wholesale_cost": round(wholesale_cost, 2),
            "buy_box_price": round(buy_box, 2),
            "net_profit": round(net_profit, 2),
            "monthly_velocity": vel,
            "competitive_fba": fba,
            "total_sellers": tot,
            "pack_count": pack_count,
            "sales_rank": sales_rank,
            "drops_90": drops_90,
            "notes": notes,
        })

    # Prioritize verified distributor matches first, then highest monthly velocity
    cleaned.sort(key=lambda x: (1 if x["vendor"] else 0, x["monthly_velocity"]), reverse=True)
    print(
        f"[SheetPush] Prepared {len(cleaned)} clean leads "
        f"(filtered {blocked_count} IP-blocked rows; {sum(1 for x in cleaned if x['vendor'])} distributor-matched).",
        flush=True,
    )
    return cleaned


def post_batch(leads: list[dict], skip_sync: bool) -> dict:
    payload = json.dumps({
        "action": "APPEND_LEADS",
        "leads": leads,
        "skip_sync": skip_sync,
    }).encode("utf-8")

    for attempt in range(1, 4):
        try:
            req = urllib.request.Request(
                WEBHOOK_URL,
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=180) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            if attempt == 3:
                raise
            print(f"[SheetPush] Retry {attempt}/3 after error: {exc}", flush=True)
            time.sleep(5 * attempt)
    return {"status": "error"}


def main() -> None:
    blocked_set, patterns = load_blocked_brands()
    print(f"[SheetPush] Loaded {len(blocked_set)} IP-blocked brands.", flush=True)

    verified_hits = load_verified_hits()
    leads = fetch_eligible_leads(blocked_set, patterns, verified_hits)
    if not leads:
        print("[SheetPush] No eligible leads to push.", flush=True)
        return

    total_added = 0
    total_chunks = (len(leads) + BATCH_SIZE - 1) // BATCH_SIZE

    for idx in range(0, len(leads), BATCH_SIZE):
        chunk = leads[idx : idx + BATCH_SIZE]
        chunk_num = (idx // BATCH_SIZE) + 1
        is_last = chunk_num == total_chunks
        res = post_batch(chunk, skip_sync=not is_last)
        added = int(res.get("count") or 0)
        total_added += added
        print(
            f"[SheetPush] Batch {chunk_num}/{total_chunks}: added={added} "
            f"total_sheet_rows={res.get('total_rows', '?')}",
            flush=True,
        )

    print(f"[SheetPush] Completed full backlog sync. New rows appended: {total_added}", flush=True)


if __name__ == "__main__":
    main()
