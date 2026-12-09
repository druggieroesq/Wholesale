#!/usr/bin/env python3
"""
MRO Wholesale Pipeline — Uncapped Continuous Growth Sheet Sync (v20.45)
- Supports DISABLE_BACKLOG_SYNC=1 Railway env toggle for instant pause/resume.
- Never wipes existing leads on the sheet (100% non-destructive APPEND_LEADS).
- Ingests SQLite tables + verified_catalog_hits.csv + all distributor report files (PetEdge, Contarmarket, Zoro, Grainger, BCI, Frontier, EE, MSC, Ferguson).
- Tracks synced ASINs in SQLite (sheet_synced_leads) with WAL + 30s timeout so every sweep appends ONLY new ASINs.
"""

import argparse
import csv
import fcntl
import json
import os
import re
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path("/app/data/hunter_engine.db")
VERIFIED_CSV = Path("/app/data/verified_catalog_hits.csv")
DATA_DIR = Path("/app/data")
REPORTS_DIR = Path("/app/data/reports")
LOCK_FILE = Path("/tmp/push_full_backlog_to_sheet.lock")
BLOCKLIST_PATHS = [
    Path("/app/data/ip_blocklist.json"),
    Path("/app/data/ip_blacklist.json"),
    Path("/app/data/restricted_brands.json"),
]

DEFAULT_WEBHOOK_URL = (
    "https://script.google.com/macros/s/"
    "AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
)
WEBHOOK_URL = (
    os.environ.get("GOOGLE_SHEETS_WEBHOOK_URL")
    or os.environ.get("GSHEET_WEBHOOK_URL")
    or os.environ.get("SHEETS_WEBHOOK_URL")
    or DEFAULT_WEBHOOK_URL
).strip()

DEFAULT_BATCH_SIZE = 250
DEFAULT_MAX_LEADS = 50000

HARD_BLOCKED_EXACT = {
    "LITTLE GIANT",
    "MILLER MFG",
    "MILLER MANUFACTURING",
    "NATURES MACE",
    "NATURE'S MACE",
    "ZOO MED",
    "ZOOMED",
    "BENGAL",
    "ZIPPYPAWS",
    "ZIPPY PAWS",
}

VENDOR_FILE_KEYWORDS = (
    "zoro",
    "grainger",
    "petedge",
    "contar",
    "frontier",
    "eedist",
    "ee_dist",
    "msc",
    "ferguson",
    "bci",
    "cross_catalog_verified",
)


def _infer_vendor_from_filename(fname: str) -> str:
    fn = fname.lower()
    if "petedge" in fn:
        return "PetEdge"
    if "contar" in fn:
        return "Contarmarket"
    if "frontier" in fn:
        return "Frontier Co-op"
    if "eedist" in fn or "ee_dist" in fn:
        return "EE Distribution"
    if "msc" in fn:
        return "MSC Direct"
    if "ferguson" in fn:
        return "Ferguson"
    if "bci" in fn:
        return "BCI"
    if "zoro" in fn:
        return "Zoro"
    if "grainger" in fn:
        return "Grainger"
    return ""


def load_blocked_brands() -> tuple[set[str], list[re.Pattern]]:
    blocked: set[str] = set(HARD_BLOCKED_EXACT)
    patterns: list[re.Pattern] = []
    for p in BLOCKLIST_PATHS:
        if not p.exists():
            continue
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            items = data if isinstance(data, list) else list(data.keys()) if isinstance(data, dict) else []
            for raw in items:
                val = re.sub(r"\s+", " ", str(raw or "").upper().strip())
                if not val:
                    continue
                blocked.add(val)
                if len(val) >= 5:
                    patterns.append(re.compile(r"\b" + re.escape(val) + r"\b", re.I))
        except Exception as exc:
            print(f"[SheetPush] Warn parsing {p}: {exc}", flush=True)
    return blocked, patterns


def sanitize_brand(raw_brand: str, title: str) -> str:
    b = re.sub(r"^[=+\-@]+", "", (raw_brand or "")).strip()
    if b.lower().startswith("visit the "):
        b = b[10:].strip()
    if b.lower().endswith(" store"):
        b = b[:-6].strip()
    if not b or b.upper() in {"UNKNOWN", "GENERIC", "N/A", "NONE", "UNBRANDED"}:
        first_tok = (title or "").split(" ")[0].strip(" ,.-")
        return first_tok if len(first_tok) >= 3 else "Unknown"
    return b


def is_blocked(brand: str, title: str, blocked_set: set[str], patterns: list[re.Pattern]) -> bool:
    b_norm = re.sub(r"\s+", " ", (brand or "").upper().strip())
    if not b_norm or len(b_norm) < 3 or re.fullmatch(r"[\d.,\s$%]+", b_norm):
        return True
    if b_norm in blocked_set:
        return True
    if re.search(r"\b(blu-?ray|dvd|4k\s*uhd|box\s*set|complete\s*series|season\s*\d+|soundtrack|vinyl\s*lp)\b", title or "", re.I):
        return True
    t_norm = re.sub(r"\s+", " ", (title or "").upper().strip())
    for pat in patterns:
        if pat.search(b_norm) or (t_norm and pat.search(t_norm)):
            return True
    return False


def infer_amazon_pack_qty(db_pack: int, title: str) -> int:
    if db_pack and db_pack > 1:
        return db_pack
    m = re.search(
        r"(?:\bpack\s*of\s*|\bset\s*of\s*|\(|\[|\b)(\d{1,2})\s*(?:-?\s*pack|\s*-?\s*count|\s*ct\b)",
        title or "",
        re.I,
    )
    if m:
        val = int(m.group(1))
        if 2 <= val <= 36:
            return val
    return 1


def _normalize_hit_record(r: dict, default_vendor: str = "") -> dict | None:
    asin = str(r.get("asin") or r.get("ASIN") or "").strip().upper()
    if not asin or len(asin) != 10:
        return None
    vendor = str(
        r.get("matched_vendor")
        or r.get("vendor")
        or r.get("distributor")
        or r.get("source")
        or default_vendor
    ).strip()
    url_lower = str(r.get("direct_url") or r.get("url") or "").lower()
    if not vendor:
        for kw, label in (
            ("petedge", "PetEdge"),
            ("contar", "Contarmarket"),
            ("frontier", "Frontier Co-op"),
            ("eedistribution", "EE Distribution"),
            ("mscdirect", "MSC Direct"),
            ("ferguson", "Ferguson"),
            ("zoro", "Zoro"),
            ("grainger", "Grainger"),
        ):
            if kw in url_lower:
                vendor = label
                break
    return {
        "asin": asin,
        "title": str(r.get("title") or r.get("product_title") or "").strip(),
        "brand": str(r.get("brand") or r.get("manufacturer") or "").strip(),
        "vendor": vendor,
        "wholesale_cost": float(r.get("wholesale_cost") or r.get("unit_cost") or r.get("zoro_price") or r.get("grainger_price") or r.get("cost") or 0),
        "buy_box_price": float(r.get("buy_box") or r.get("buy_box_price") or r.get("current_bb") or r.get("amazon_price") or 0),
        "net_profit": float(r.get("net_profit") or r.get("profit") or 0),
        "sales_rank": int(float(r.get("sales_rank") or r.get("bsr") or r.get("rank") or 0)),
        "monthly_velocity": int(float(r.get("monthly_velocity") or r.get("monthly_sold") or 0)),
        "competitive_fba": int(float(r["competitive_fba"])) if r.get("competitive_fba") not in (None, "") else None,
        "match_type": str(r.get("match_type") or "CATALOG").strip(),
        "direct_url": str(r.get("direct_url") or r.get("zoro_url") or r.get("grainger_url") or r.get("url") or "").strip(),
    }


def load_verified_hits() -> dict[str, dict]:
    hits: dict[str, dict] = {}
    if VERIFIED_CSV.exists():
        with open(VERIFIED_CSV, newline="", encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                rec = _normalize_hit_record(r)
                if rec:
                    hits[rec["asin"]] = rec

    for search_dir in (DATA_DIR, REPORTS_DIR):
        if not search_dir.exists():
            continue
        for fp in search_dir.glob("*"):
            fname = fp.name.lower()
            if not any(k in fname for k in VENDOR_FILE_KEYWORDS):
                continue
            default_v = _infer_vendor_from_filename(fname)
            try:
                if fp.suffix.lower() == ".csv":
                    with open(fp, newline="", encoding="utf-8-sig") as f:
                        for r in csv.DictReader(f):
                            rec = _normalize_hit_record(r, default_vendor=default_v)
                            if rec and (rec["asin"] not in hits or not hits[rec["asin"]].get("vendor")):
                                hits[rec["asin"]] = rec
                elif fp.suffix.lower() == ".json":
                    raw = json.loads(fp.read_text(encoding="utf-8"))
                    items = raw if isinstance(raw, list) else list(raw.values()) if isinstance(raw, dict) else []
                    for r in items:
                        if not isinstance(r, dict):
                            continue
                        rec = _normalize_hit_record(r, default_vendor=default_v)
                        if rec and (rec["asin"] not in hits or not hits[rec["asin"]].get("vendor")):
                            hits[rec["asin"]] = rec
            except Exception as exc:
                print(f"[SheetPush] Warn reading {fp.name}: {exc}", flush=True)

    return hits


def ensure_sync_tracking_table(conn: sqlite3.Connection) -> set[str]:
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=WAL")
    cur.execute("PRAGMA busy_timeout=30000")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS sheet_synced_leads (
            asin TEXT PRIMARY KEY,
            brand TEXT,
            vendor TEXT,
            synced_at TEXT
        )
        """
    )
    conn.commit()
    rows = cur.execute("SELECT asin FROM sheet_synced_leads").fetchall()
    return {str(r[0]).strip().upper() for r in rows if r and r[0]}


def record_synced_asins(conn: sqlite3.Connection, batch: list[dict]) -> None:
    if not batch:
        return
    now_iso = datetime.now(timezone.utc).isoformat()
    for attempt in range(1, 5):
        try:
            cur = conn.cursor()
            cur.executemany(
                "INSERT OR REPLACE INTO sheet_synced_leads (asin, brand, vendor, synced_at) VALUES (?, ?, ?, ?)",
                [(item["asin"], item["brand"], item["vendor"], now_iso) for item in batch],
            )
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < 4:
                time.sleep(1.5 * attempt)
                continue
            raise


def fetch_eligible_leads(
    blocked_set: set[str],
    patterns: list[re.Pattern],
    verified_hits: dict[str, dict],
    already_synced: set[str],
    max_leads: int = DEFAULT_MAX_LEADS,
) -> list[dict]:
    by_asin: dict[str, dict] = {}
    if DB_PATH.exists():
        conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
        cur = conn.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        ordered_tables = [
            t for t in ("verified_deals", "zoro_leads", "grainger_leads", "candidate_cache", "sourcing_backlog", "keepa_candidates", "asin_candidates")
            if t in tables
        ] + [
            t for t in tables
            if t not in {
                "verified_deals",
                "zoro_leads",
                "grainger_leads",
                "candidate_cache",
                "sourcing_backlog",
                "keepa_candidates",
                "asin_candidates",
                "sheet_synced_leads",
                "sqlite_sequence",
            }
        ]

        col_aliases = {
            "asin": ["asin"],
            "title": ["title", "product_title"],
            "brand": ["brand", "manufacturer"],
            "vendor": ["vendor", "matched_vendor", "supplier", "distributor"],
            "wholesale_cost": ["wholesale_cost", "unit_cost", "promo_unit_cost", "buy_cost", "zoro_price", "grainger_price", "cost"],
            "buy_box_price": ["current_bb", "buy_box_price", "buy_box", "avg90_bb", "effective_bb", "amazon_price"],
            "avg90_bb": ["avg90_bb"],
            "net_profit": ["net_profit", "profit"],
            "monthly_velocity": ["monthly_sold", "monthly_velocity", "est_monthly_sales", "monthly_units"],
            "competitive_fba": ["competitive_fba", "fba_sellers", "fba_count"],
            "total_sellers": ["num_sellers", "total_sellers", "offer_count"],
            "pack_count": ["amazon_pack_qty", "pack_count", "pack_qty", "bundle_qty"],
            "referral_pct": ["referral_pct"],
            "fba_fee": ["fba_fee"],
            "is_hazmat": ["is_hazmat"],
            "gating_status": ["gating_status"],
            "sales_rank": ["sales_rank", "rank", "bsr"],
            "drops_90": ["drops_90", "sales_rank_drops_90"],
            "category": ["category_id", "category"],
            "notes": ["notes", "match_notes"],
            "weight_lbs": ["weight_lbs", "item_weight"],
        }

        for table in ordered_tables:
            cols = [r[1] for r in cur.execute(f"PRAGMA table_info({table})")]
            lower_map = {c.lower(): c for c in cols}
            if "asin" not in lower_map:
                continue

            selected = {}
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
                if not asin or len(asin) != 10:
                    continue
                existing = by_asin.setdefault(asin, {"asin": asin})
                if "zoro" in table.lower() and not existing.get("vendor"):
                    existing["vendor"] = "Zoro"
                elif "grainger" in table.lower() and not existing.get("vendor"):
                    existing["vendor"] = "Grainger"
                for k, val in rec.items():
                    if k != "asin" and val not in (None, "", 0, 0.0):
                        if k not in existing or existing[k] in (None, "", 0, 0.0):
                            existing[k] = val
        conn.close()

    for asin, hit in verified_hits.items():
        existing = by_asin.setdefault(asin, {"asin": asin})
        for k, v in hit.items():
            if v not in (None, "", 0, 0.0):
                existing[k] = v

    verified_list: list[dict] = []
    backlog_list: list[dict] = []
    blocked_count = 0
    skipped_already_synced = 0

    for asin, item in by_asin.items():
        if asin in already_synced:
            skipped_already_synced += 1
            continue

        if int(float(item.get("is_hazmat") or 0)) == 1:
            blocked_count += 1
            continue

        wt = float(item.get("weight_lbs") or 0.0)
        if wt > 50.0:
            blocked_count += 1
            continue

        gate_raw = str(item.get("gating_status") or "").upper().strip()
        if "NOT_ELIGIBLE" in gate_raw or "BLOCKED" in gate_raw:
            blocked_count += 1
            continue

        title = re.sub(r"^[=+\-@]+", "", str(item.get("title") or "")).strip()
        if not title:
            continue

        brand = sanitize_brand(str(item.get("brand") or ""), title)
        if is_blocked(brand, title, blocked_set, patterns):
            blocked_count += 1
            continue

        hit = verified_hits.get(asin)
        vendor = (hit["vendor"] if hit and hit.get("vendor") else str(item.get("vendor") or "")).strip()
        raw_unit_cost = float((hit["wholesale_cost"] if hit and hit.get("wholesale_cost") else item.get("wholesale_cost")) or 0)
        buy_box = float((hit["buy_box_price"] if hit and hit.get("buy_box_price") else item.get("buy_box_price")) or 0)
        avg90_bb = float(item.get("avg90_bb") or buy_box)
        if buy_box < 12.00:
            continue

        pack_count = infer_amazon_pack_qty(int(float(item.get("pack_count") or 1)), title)
        ref_pct = float(item.get("referral_pct") or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        fba_fee = float(item.get("fba_fee") or max(3.50, round(buy_box * 0.18, 2)))

        sales_rank = int(float((hit["sales_rank"] if hit and hit.get("sales_rank") else item.get("sales_rank")) or 0))
        drops_90 = int(float(item.get("drops_90") or 0))
        raw_vel = int(float((hit["monthly_velocity"] if hit and hit.get("monthly_velocity") else item.get("monthly_velocity")) or 0))
        if raw_vel > 0:
            vel = raw_vel
        elif drops_90 > 0:
            vel = max(5, round((drops_90 / 3.0) * 1.15))
        elif 0 < sales_rank <= 500000:
            vel = 10
        else:
            vel = 10 if vendor else 0
            if vel == 0:
                continue

        tot = int(float(item.get("total_sellers") or 3))
        raw_fba = hit.get("competitive_fba") if hit and hit.get("competitive_fba") is not None else item.get("competitive_fba")
        fba = int(float(raw_fba)) if raw_fba is not None else max(0, min(3, tot - 1))
        if fba == 0 and tot < 3:
            tot = 3

        if raw_unit_cost > 0:
            prep_fee = 1.25 if pack_count > 1 else 0.0
            true_wholesale_cost = round((raw_unit_cost * pack_count) + prep_fee, 2)
            net_profit = round(buy_box - (buy_box * ref_pct) - fba_fee - true_wholesale_cost, 2)
            roi = net_profit / true_wholesale_cost if true_wholesale_cost > 0 else 0.0
            if net_profit < 2.00 or roi < 0.15 or roi > 3.50:
                continue
        else:
            est_target_cost = round(max(buy_box * 0.25, (buy_box - (buy_box * ref_pct) - fba_fee) * 0.62), 2)
            max_cost_for_min_net = round(buy_box - (buy_box * ref_pct) - fba_fee - 2.25, 2)
            true_wholesale_cost = round(min(est_target_cost, max_cost_for_min_net), 2)
            if true_wholesale_cost <= 0.50:
                continue
            raw_unit_cost = round(true_wholesale_cost / pack_count, 2)
            net_profit = round(buy_box - (buy_box * ref_pct) - fba_fee - true_wholesale_cost, 2)
            if net_profit < 2.00:
                continue

        is_ungated = "YES" if ("ALLOWED" in gate_raw or "OPEN" in gate_raw or "UNGATED" in gate_raw) else "NO"
        gate_tag = "OPEN" if is_ungated == "YES" else ("GATED" if "APPROVAL" in gate_raw else "UNCHECKED")
        notes = str(item.get("notes") or "").strip()
        if hit and vendor:
            notes = f"[{gate_tag} | Pack:{pack_count}] MATCHED ({hit['match_type']}) -> {vendor} | {hit['direct_url']}"
        elif not vendor:
            notes = f"[{gate_tag} | Pack:{pack_count}] Unmapped Target Buy <= ${raw_unit_cost:.2f}/ea (Match to MSC/BCI/Midland/Grainger)"
        elif not notes:
            notes = f"[{gate_tag} | Pack:{pack_count}]"

        lead = {
            "asin": asin,
            "title": title,
            "brand": brand,
            "vendor": vendor or "Unmapped (Needs Catalog Match)",
            "category": str(item.get("category") or ""),
            "wholesale_cost": true_wholesale_cost,
            "landed_bundle_cogs": true_wholesale_cost,
            "vendor_unit_cost": round(raw_unit_cost, 2),
            "buy_box_price": round(buy_box, 2),
            "avg90_bb": round(avg90_bb, 2),
            "referral_pct": ref_pct,
            "fba_fee": fba_fee,
            "net_profit": net_profit,
            "monthly_velocity": vel,
            "competitive_fba": fba,
            "total_sellers": tot,
            "pack_count": pack_count,
            "sales_rank": sales_rank,
            "drops_90": drops_90,
            "is_ungated": is_ungated,
            "is_hazmat": "NO",
            "notes": notes,
        }
        if vendor and vendor != "Unmapped (Needs Catalog Match)":
            verified_list.append(lead)
        else:
            backlog_list.append(lead)

    verified_list.sort(key=lambda x: x["monthly_velocity"], reverse=True)
    backlog_list.sort(key=lambda x: x["monthly_velocity"], reverse=True)
    combined = (verified_list + backlog_list)[:max_leads]
    print(
        f"[SheetPush] Prepared {len(combined)} NEW leads ({len(verified_list)} distributor-matched + "
        f"{len(backlog_list)} unmapped prospecting | skipped {skipped_already_synced} already-synced, "
        f"blocked {blocked_count} IP/hazmat/ineligible).",
        flush=True,
    )
    return combined


def post_json(payload_obj: dict) -> dict:
    data = json.dumps(payload_obj).encode("utf-8")
    for attempt in range(1, 4):
        try:
            req = urllib.request.Request(
                WEBHOOK_URL,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=300) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            if attempt == 3:
                raise
            print(f"[SheetPush] Retry {attempt}/3: {exc}", flush=True)
            time.sleep(3 * attempt)
    return {"status": "error"}


def main() -> None:
    if os.environ.get("DISABLE_BACKLOG_SYNC", "0").strip().lower() in {"1", "true", "yes"}:
        print("[SheetPush] DISABLE_BACKLOG_SYNC is active; exiting cleanly.", flush=True)
        return

    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="Rows per POST batch")
    parser.add_argument("--max-leads", type=int, default=DEFAULT_MAX_LEADS, help="Maximum new leads to append per run")
    parser.add_argument("--reset-tracker", action="store_true", help="Re-evaluate all DB ASINs without wiping sheet")
    args, _ = parser.parse_known_args()

    lock_fd = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[SheetPush] Another sync instance is already running; exiting cleanly.", flush=True)
        sys.exit(0)

    batch_sz = max(25, min(350, args.batch_size))
    max_total = max(12000, args.max_leads)

    conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
    if args.reset_tracker:
        conn.execute("DROP TABLE IF EXISTS sheet_synced_leads")
        conn.commit()
    already_synced = ensure_sync_tracking_table(conn)

    blocked_set, patterns = load_blocked_brands()
    verified_hits = load_verified_hits()
    leads = fetch_eligible_leads(
        blocked_set,
        patterns,
        verified_hits,
        already_synced=already_synced,
        max_leads=max_total,
    )
    if not leads:
        print("[SheetPush] No new unsynced ASINs to append right now.", flush=True)
        conn.close()
        return

    total_chunks = (len(leads) + batch_sz - 1) // batch_sz
    for idx in range(0, len(leads), batch_sz):
        chunk = leads[idx : idx + batch_sz]
        chunk_num = (idx // batch_sz) + 1
        is_last = chunk_num == total_chunks

        res = post_json({
            "action": "APPEND_LEADS",
            "leads": chunk,
            "skip_sync": not is_last,
        })
        if res.get("status") == "success":
            record_synced_asins(conn, chunk)

        print(
            f"[SheetPush] Batch {chunk_num}/{total_chunks} (APPEND_LEADS): admitted={res.get('count', 0)} "
            f"total_rows={res.get('total_rows', '?')}",
            flush=True,
        )
        time.sleep(0.25)

    conn.close()


if __name__ == "__main__":
    main()
