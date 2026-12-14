cat << 'EOF' > /app/tools/push_full_backlog_to_sheet.py
#!/usr/bin/env python3
"""
tools/push_full_backlog_to_sheet.py (v20.68 — Full 10k+ Unmapped & Distributor Sync + HTML Rate-Limit Retry)
----------------------------------------------------------------------------------------------------------
- Coordinates via `/tmp/sheet_webhook.lock` so `push_full_backlog_to_sheet.py` and
  `sp_api_restrictions_daemon.py` never collide on Google Apps Script's `ScriptLock`.
- Properly detects Google Apps Script HTML rate-limit/429 responses on HTTP 200 and backs off
  instead of silently treating HTML pages as `{"status": "ok"}`.
- Aligns Python modeled candidate thresholds (`our_share >= 0.5`, `our_monthly_profit >= 25.0`)
  with `Code.gs` v20.68 so the full ~10,000-11,250 row candidate & distributor pipeline syncs.
- Supports `--skip-first` to resume directly from unpushed tail records without wasting batch calls.
"""

import os
import re
import time
import math
import fcntl
import argparse
import sqlite3
import requests
from pathlib import Path

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
    )
)

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = Path(__file__).resolve().parent.parent / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BLOCKED_ASINS = {"B0FHHLY2D7", "B0GFTK78F2", "B00000TEST"}
BLOCKED_TITLE_TERMS = ("ceiling fan", "chandelier", "pendant light", "floor lamp", "table lamp", "area rug")
PRIORITY_NEW_VENDORS = {
    "GRAINGER",
    "CONTARMARKET",
    "ZORO",
    "PRIME NATIONAL",
    "EEDISTRIBUTION",
    "EE DISTRIBUTION",
    "FERGUSON",
    "JB TOOLS",
    "JB",
    "MSC DIRECT",
    "MIDLAND METAL",
    "BCI",
    "IMPERIAL DADE",
    "FASTENAL",
    "FRONTIER",
    "FRONTIER CO-OP",
    "AFFIRMA",
    "MARLO BEAUTY",
    "MARLO BEAUTY SUPPLY",
    "PETEDGE",
    "MOTION INDUSTRIES",
    "ATLANTIC SPICE",
}


def normalize_vendor_name(vendor: str) -> str:
    if not vendor:
        return ""
    v = str(vendor).strip()
    if re.match(r"^GRAINGER\s*\(", v, re.I):
        return "GRAINGER"
    if v.upper() in ("EEDISTRIBUTION", "EE DISTRIBUTION"):
        return "EE DISTRIBUTION"
    if v.upper() in ("JB", "JB TOOLS"):
        return "JB TOOLS"
    return v


def is_verified_vendor(vendor: str) -> bool:
    if not vendor:
        return False
    v = normalize_vendor_name(vendor).strip().lower()
    if (
        not v
        or "unmapped" in v
        or "contour" in v
        or v.startswith("target brand:")
        or v in ("unknown", "none", "local hub", "distributor catalog")
    ):
        return False
    return True


def post_with_retry(payload: dict, timeout: int = 180, retries: int = 5) -> dict:
    for attempt in range(1, retries + 1):
        try:
            r = requests.post(WEBHOOK_URL, json=payload, timeout=timeout)
            if r.status_code == 200:
                try:
                    res = r.json()
                except Exception:
                    print(f"    [Attempt {attempt}/{retries}] HTML rate-limit response on HTTP 200; backing off...", flush=True)
                    time.sleep(8.0 * attempt)
                    continue
                if res.get("status") in ("locked", "error"):
                    print(f"    [Attempt {attempt}/{retries}] Apps Script {res.get('status')}: {res.get('message', '')}; retrying...", flush=True)
                    time.sleep(6.0 * attempt)
                    continue
                return res
            print(f"    [Attempt {attempt}/{retries}] HTTP {r.status_code}", flush=True)
        except Exception as e:
            print(f"    [Attempt {attempt}/{retries}] Timeout/error: {e}", flush=True)
        time.sleep(6.0 * attempt)
    return {"status": "failed"}


def run_pipeline_sync(
    batch_size: int = 200,
    max_modeled: int = 8500,
    max_leads: int = 50000,
    wipe_first: bool = False,
    skip_first: int = 0,
):
    t0 = time.time()
    print("=" * 72, flush=True)
    print("STARTING REAL-KEEPA PIPELINE SYNC (v20.68 — FULL 10K+ UNMAPPED & DISTRIBUTOR SYNC)", flush=True)
    print("=" * 72, flush=True)

    if not os.path.exists(DB_PATH):
        print(f"Database not found at {DB_PATH}; aborting sync.", flush=True)
        return

    lock_fp = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("Another sheet sync is already active; skipping overlapping run.", flush=True)
        lock_fp.close()
        return

    try:
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        conn.execute("PRAGMA temp_store = MEMORY")
        cur = conn.cursor()

        cur.execute("""
            CREATE TABLE IF NOT EXISTS rejected_asins (
                asin TEXT PRIMARY KEY,
                reason TEXT,
                rejected_at TEXT
            )
        """)
        conn.commit()

        cur.execute("SELECT asin FROM rejected_asins")
        rejected_asins = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

        cur.execute("PRAGMA table_info(verified_deals)")
        vd_cols = {r["name"] for r in cur.fetchall()}

        cur.execute("PRAGMA table_info(candidate_cache)")
        cc_cols = {r["name"] for r in cur.fetchall()}

        exact_leads = []
        modeled_leads = []
        seen = set()

        if vd_cols:
            vd_notes_col = "COALESCE(v.notes, '')" if "notes" in vd_cols else "''"
            vd_url_col = "COALESCE(v.direct_url, '')" if "direct_url" in vd_cols else "''"
            vd_status_col = "COALESCE(v.status, 'ACTIVE')" if "status" in vd_cols else "'ACTIVE'"
            vd_vel_col = "COALESCE(v.monthly_velocity, 0)" if "monthly_velocity" in vd_cols else "0"
            vd_rank_col = "COALESCE(v.sales_rank, 0)" if "sales_rank" in vd_cols else "0"

            cc_join_select = """
                COALESCE(c.amazon_pack_qty, 1) AS pack_count,
                COALESCE(c.monthly_sold, 0) AS cc_monthly_sold,
                COALESCE(c.drops_90, 0) AS cc_drops_90,
                COALESCE(c.num_sellers, 3) AS num_sellers,
                c.competitive_fba AS competitive_fba,
                COALESCE(c.avg90_bb, 0) AS avg90_bb,
                COALESCE(c.gating_status, 'NO') AS gating_status,
                COALESCE(c.is_hazmat, 0) AS is_hazmat,
                COALESCE(c.referral_pct, 0.15) AS referral_pct,
                COALESCE(c.fba_fee, 0) AS fba_fee
            """ if cc_cols else """
                1 AS pack_count, 0 AS cc_monthly_sold, 0 AS cc_drops_90,
                3 AS num_sellers, NULL AS competitive_fba, 0 AS avg90_bb,
                'NO' AS gating_status, 0 AS is_hazmat, 0.15 AS referral_pct, 0 AS fba_fee
            """

            join_clause = "LEFT JOIN candidate_cache c ON UPPER(TRIM(v.asin)) = UPPER(TRIM(c.asin))" if cc_cols else ""

            cur.execute(f"""
                SELECT
                    v.asin,
                    COALESCE(NULLIF(v.title, ''), {'c.title' if cc_cols else "''"}) AS title,
                    COALESCE(NULLIF(v.brand, ''), {'c.brand' if cc_cols else "''"}) AS brand,
                    v.vendor AS vendor,
                    COALESCE(v.wholesale_cost, 0) AS wholesale_cost,
                    COALESCE(v.buy_box_price, {'NULLIF(c.avg90_bb, 0), c.current_bb,' if cc_cols else ''} 0) AS buy_box_price,
                    COALESCE(v.net_profit, 0) AS stored_net_profit,
                    {vd_rank_col} AS sales_rank,
                    {vd_vel_col} AS vd_velocity,
                    {vd_notes_col} AS notes,
                    {vd_url_col} AS direct_url,
                    {vd_status_col} AS status,
                    {cc_join_select}
                FROM verified_deals v
                {join_clause}
            """)

            for r in cur:
                asin = str(r["asin"] or "").strip().upper()
                status_up = str(r["status"] or "ACTIVE").strip().upper()
                if status_up in ("REJECTED", "BLOCKED_IP_BRAND", "PRIVATE_LABEL_TRAP"):
                    rejected_asins.add(asin)
                    continue
                if len(asin) != 10 or asin in BLOCKED_ASINS or asin in rejected_asins or asin in seen:
                    continue

                title = str(r["title"] or "").strip()
                brand = str(r["brand"] or "").strip()
                if not brand or len(brand) < 2:
                    continue
                if any(term in title.lower() for term in BLOCKED_TITLE_TERMS):
                    continue

                vendor = normalize_vendor_name(str(r["vendor"] or "").strip())
                if "contour" in vendor.lower():
                    continue
                verified = is_verified_vendor(vendor)
                bb = float(r["buy_box_price"] or 0.0)
                ws = float(r["wholesale_cost"] or 0.0)
                min_bb = 6.50 if verified else 8.50
                if bb < min_bb or ws <= 0.05 or ws >= bb:
                    continue

                vd_vel = int(r["vd_velocity"] or 0)
                ms = int(r["cc_monthly_sold"] or 0)
                d90 = int(r["cc_drops_90"] or 0)
                real_vel = vd_vel if vd_vel > 0 else (ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 5))

                ref_pct = float(r["referral_pct"] or 0.15)
                if ref_pct > 1.0:
                    ref_pct /= 100.0
                if bb < 10.0 and ref_pct >= 0.15:
                    ref_pct = 0.08
                fba_fee = float(r["fba_fee"] or 0.0) or max(3.15, bb * 0.17)
                calc_net = round(bb - (bb * ref_pct) - fba_fee - ws, 2)
                net_profit = float(r["stored_net_profit"] or 0.0)
                if net_profit <= 0.0 or net_profit >= bb:
                    net_profit = calc_net
                if net_profit <= 0.0:
                    continue

                roi_pct = (net_profit / ws) * 100.0
                max_roi = 1000.0 if verified else 400.0
                if roi_pct < 15.0 or roi_pct > max_roi:
                    continue

                total_sellers = max(1, int(r["num_sellers"] or 3))
                comp_fba = (
                    max(0, int(r["competitive_fba"]))
                    if ("competitive_fba" in r.keys() and r["competitive_fba"] is not None)
                    else (max(1, min(4, total_sellers - 1)) if total_sellers > 1 else 0)
                )
                our_share = round(real_vel / (comp_fba + 1), 1)
                if not verified and our_share < 0.5:
                    continue

                cost_source = "CATALOG_EXACT" if verified else "MODELED_ESTIMATE"
                clean_vendor = vendor.upper() if verified else "Unmapped (Needs Catalog Match)"
                notes_str = str(r["notes"] or "").strip()
                is_ungated = (
                    "YES"
                    if (
                        status_up == "READY_TO_BUY"
                        or "[UNGATED]" in notes_str.upper()
                        or str(r["gating_status"]).upper() in ("UNGATED", "APPROVED", "YES", "UNRESTRICTED", "AUTO_UNGATED")
                    )
                    else "NO"
                )
                seen.add(asin)
                item = {
                    "asin": asin,
                    "title": title,
                    "brand": brand,
                    "pack_count": int(r["pack_count"] or 1),
                    "monthly_velocity": real_vel,
                    "drops_90": d90,
                    "sales_rank": int(r["sales_rank"] or 0),
                    "competitive_fba": comp_fba,
                    "total_sellers": total_sellers,
                    "buy_box_price": bb,
                    "avg90_bb": float(r["avg90_bb"] or 0.0),
                    "wholesale_cost": ws,
                    "cost_source": cost_source,
                    "net_profit": net_profit,
                    "roi_pct": round(roi_pct, 2),
                    "vendor": clean_vendor,
                    "notes": notes_str,
                    "direct_url": str(r["direct_url"] or "").strip(),
                    "status": status_up,
                    "is_ungated": is_ungated,
                    "is_hazmat": "YES" if r["is_hazmat"] else "NO",
                }
                if verified:
                    exact_leads.append(item)
                else:
                    modeled_leads.append(item)

        print(f"Loaded {len(exact_leads)} exact + {len(modeled_leads)} modeled deals from verified_deals in {time.time() - t0:.1f}s", flush=True)

        if cc_cols and max_modeled > 0:
            cur.execute("""
                SELECT
                    c.asin, c.title, c.brand,
                    COALESCE(c.amazon_pack_qty, 1) AS pack_count,
                    COALESCE(c.monthly_sold, 0) AS monthly_sold,
                    COALESCE(c.drops_90, 0) AS drops_90,
                    COALESCE(c.sales_rank, 0) AS sales_rank,
                    COALESCE(c.num_sellers, 3) AS num_sellers,
                    c.competitive_fba AS competitive_fba,
                    COALESCE(NULLIF(c.avg90_bb, 0), c.current_bb, 0) AS buy_box_price,
                    COALESCE(c.avg90_bb, 0) AS avg90_bb,
                    COALESCE(c.wholesale_cost, 0) AS wholesale_cost,
                    COALESCE(c.matched_vendor, 'Unmapped (Needs Catalog Match)') AS vendor,
                    COALESCE(c.gating_status, 'NO') AS gating_status,
                    COALESCE(c.is_hazmat, 0) AS is_hazmat,
                    COALESCE(c.referral_pct, 0.15) AS referral_pct,
                    COALESCE(c.fba_fee, 0) AS fba_fee
                FROM candidate_cache c
                WHERE (c.monthly_sold > 0 OR c.drops_90 > 0)
                  AND COALESCE(NULLIF(c.avg90_bb, 0), c.current_bb, 0) >= 8.50
            """)

            for r in cur:
                asin = str(r["asin"] or "").strip().upper()
                if len(asin) != 10 or asin in BLOCKED_ASINS or asin in rejected_asins or asin in seen:
                    continue

                title = str(r["title"] or "").strip()
                brand = str(r["brand"] or "").strip()
                if not brand or len(brand) < 2:
                    continue
                if any(term in title.lower() for term in BLOCKED_TITLE_TERMS):
                    continue

                ms = int(r["monthly_sold"] or 0)
                d90 = int(r["drops_90"] or 0)
                real_vel = ms if ms > 0 else max(1, round((d90 / 3.0) * 1.15))

                bb = float(r["buy_box_price"] or 0.0)
                raw_ws = float(r["wholesale_cost"] or 0.0)
                vendor = normalize_vendor_name(str(r["vendor"] or "Unmapped (Needs Catalog Match)").strip())
                if "contour" in vendor.lower():
                    continue
                verified = is_verified_vendor(vendor)

                if verified and raw_ws > 0.05:
                    ws = raw_ws
                    cost_source = "CATALOG_EXACT"
                else:
                    ws = round(bb * 0.42, 2)
                    cost_source = "MODELED_ESTIMATE"
                    vendor = "Unmapped (Needs Catalog Match)"

                if ws >= bb:
                    continue

                ref_pct = float(r["referral_pct"] or 0.15)
                if ref_pct > 1.0:
                    ref_pct /= 100.0
                if bb < 10.0 and ref_pct >= 0.15:
                    ref_pct = 0.08
                fba_fee = float(r["fba_fee"] or 0.0) or max(3.15, bb * 0.17)
                net_profit = round(bb - (bb * ref_pct) - fba_fee - ws, 2)
                if net_profit <= 0.0:
                    continue

                roi_pct = (net_profit / ws) * 100.0
                max_roi = 1000.0 if verified else 400.0
                if roi_pct < 15.0 or roi_pct > max_roi:
                    continue

                total_sellers = max(1, int(r["num_sellers"] or 3))
                comp_fba = (
                    max(0, int(r["competitive_fba"]))
                    if ("competitive_fba" in r.keys() and r["competitive_fba"] is not None)
                    else (max(1, min(4, total_sellers - 1)) if total_sellers > 1 else 0)
                )
                our_share = round(real_vel / (comp_fba + 1), 1)
                our_monthly_profit = round(our_share * net_profit, 2)

                if cost_source == "MODELED_ESTIMATE" and (our_share < 0.5 or our_monthly_profit < 25.0):
                    continue
                if cost_source == "CATALOG_EXACT" and our_share < 0.5:
                    continue

                seen.add(asin)
                item = {
                    "asin": asin,
                    "title": title,
                    "brand": brand,
                    "pack_count": int(r["pack_count"] or 1),
                    "monthly_velocity": real_vel,
                    "drops_90": d90,
                    "sales_rank": int(r["sales_rank"] or 0),
                    "competitive_fba": comp_fba,
                    "total_sellers": total_sellers,
                    "buy_box_price": bb,
                    "avg90_bb": float(r["avg90_bb"] or 0.0),
                    "wholesale_cost": ws,
                    "cost_source": cost_source,
                    "net_profit": net_profit,
                    "roi_pct": round(roi_pct, 2),
                    "vendor": vendor.upper() if verified else vendor,
                    "notes": "",
                    "direct_url": "",
                    "status": "ACTIVE",
                    "is_ungated": "YES" if str(r["gating_status"]).upper() in ("UNGATED", "APPROVED", "YES", "UNRESTRICTED", "AUTO_UNGATED") else "NO",
                    "is_hazmat": "YES" if r["is_hazmat"] else "NO",
                }
                if verified:
                    exact_leads.append(item)
                else:
                    modeled_leads.append(item)

        conn.close()

        exact_leads.sort(
            key=lambda x: (
                1 if x["is_ungated"] == "YES" else 0,
                1 if x["vendor"] in PRIORITY_NEW_VENDORS else 0,
                x["monthly_velocity"] * x["net_profit"],
            ),
            reverse=True,
        )
        modeled_leads.sort(
            key=lambda x: (
                1 if x["is_ungated"] == "YES" else 0,
                x["monthly_velocity"] * x["net_profit"],
            ),
            reverse=True,
        )
        modeled_leads = modeled_leads[:max_modeled]

        qualifying = exact_leads + modeled_leads
        if max_leads > 0:
            qualifying = qualifying[:max_leads]
        if skip_first > 0:
            qualifying = qualifying[skip_first:]

        total_records = len(qualifying)
        print(
            f"Total leads clearing thresholds in {time.time() - t0:.1f}s: {total_records} "
            f"(CATALOG_EXACT={len(exact_leads)}, MODELED_ESTIMATE={len(modeled_leads)}, skip_first={skip_first})",
            flush=True,
        )
        if total_records == 0:
            return

        if wipe_first:
            wipe_res = post_with_retry({"action": "WIPE_DATA", "preserve_formulas": True, "preserve_tab_order": True}, timeout=180)
            print(f"WIPE_DATA (clearing stale borders & purged rows) -> {wipe_res}", flush=True)
            time.sleep(2.0)

        total_batches = math.ceil(total_records / batch_size)
        for idx in range(0, total_records, batch_size):
            chunk = qualifying[idx : idx + batch_size]
            batch_num = (idx // batch_size) + 1
            res = post_with_retry({
                "action": "APPEND_LEADS",
                "leads": chunk,
                "preserve_formulas": True,
                "preserve_tab_order": True,
                "sort_ungated_roi": True,
                "skip_sync": True,
            }, timeout=180)
            print(f"  [{batch_num}/{total_batches}] APPEND_LEADS ({len(chunk)} rows) -> {res.get('status')} (added={res.get('count', '?')})", flush=True)
            time.sleep(2.5)

        fin = post_with_retry({
            "action": "REPAIR_SCHEMA",
            "preserve_formulas": True,
            "preserve_tab_order": True,
            "sort_ungated_roi": True,
            "clean_borders": True,
        }, timeout=240)
        print(f"Final REPAIR_SCHEMA & Unified Border Refresh -> {fin}", flush=True)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--max-modeled", type=int, default=8500)
    parser.add_argument("--max-leads", type=int, default=50000)
    parser.add_argument("--wipe-first", action="store_true", help="Wipe old data/borders before rebuilding unified table")
    parser.add_argument("--skip-first", type=int, default=0, help="Skip first N already-synced records")
    args = parser.parse_args()
    run_pipeline_sync(
        batch_size=args.batch_size,
        max_modeled=args.max_modeled,
        max_leads=args.max_leads,
        wipe_first=args.wipe_first,
        skip_first=args.skip_first,
    )
EOF
chmod +x /app/tools/push_full_backlog_to_sheet.py
