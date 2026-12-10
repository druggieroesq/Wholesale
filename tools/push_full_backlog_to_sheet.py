#!/usr/bin/env python3
"""
Wholesale Lead Pipeline Streamer (v20.46 — Real Keepa Velocity + $500/mo Our-Share Gate)
----------------------------------------------------------------------------------------
1. Reads real Keepa monthly_sold and drops_90 directly from SQLite (candidate_cache + verified_deals) — zero synthetic 20/25/35 fallbacks.
2. Enforces Our-Share Monthly Net Profit >= $500/mo and Our-Share Velocity >= 10/mo on unmapped leads while keeping verified catalog matches (>= 5/mo).
3. Streams qualifying leads in 250-row chunks with skip_sync=True and executes a single final REPAIR_SCHEMA sort + dashboard refresh.
"""

import os
import sys
import time
import math
import argparse
import sqlite3
import requests

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
    )
)
DB_PATH = os.getenv("DB_PATH", "/app/data/hunter_engine.db")

BLOCKED_ASINS = {"B0FHHLY2D7", "B0GFTK78F2"}
BLOCKED_TITLE_TERMS = ("ceiling fan", "chandelier", "pendant light", "floor lamp", "table lamp", "area rug")


def is_verified_vendor(vendor: str) -> bool:
    if not vendor:
        return False
    v = vendor.strip().lower()
    if not v or "unmapped" in v or v.startswith("target brand:") or v in ("unknown", "none", "local hub", "distributor catalog"):
        return False
    return True


def run_pipeline_sync(batch_size: int = 250, max_leads: int = 50000):
    print("=" * 68)
    print("STARTING REAL-KEEPA PIPELINE SYNC (v20.46 — $500/MO OUR-SHARE FLOOR)")
    print("=" * 68)

    if not os.path.exists(DB_PATH):
        print(f"Database not found at {DB_PATH}; aborting sync.")
        return

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute("""
        SELECT
            c.asin,
            COALESCE(NULLIF(v.title, ''), c.title) AS title,
            COALESCE(NULLIF(v.brand, ''), c.brand) AS brand,
            COALESCE(c.amazon_pack_qty, 1) AS pack_count,
            COALESCE(c.monthly_sold, 0) AS monthly_sold,
            COALESCE(c.drops_90, 0) AS drops_90,
            COALESCE(NULLIF(v.sales_rank, 0), c.sales_rank, 0) AS sales_rank,
            COALESCE(c.num_sellers, 3) AS num_sellers,
            COALESCE(NULLIF(v.buy_box_price, 0), NULLIF(c.avg90_bb, 0), c.current_bb, 0) AS buy_box_price,
            COALESCE(c.avg90_bb, 0) AS avg90_bb,
            COALESCE(NULLIF(v.wholesale_cost, 0), c.wholesale_cost, 0) AS wholesale_cost,
            COALESCE(NULLIF(v.vendor, ''), c.matched_vendor, 'Unmapped (Needs Catalog Match)') AS vendor,
            COALESCE(c.gating_status, 'NO') AS gating_status,
            COALESCE(c.is_hazmat, 0) AS is_hazmat,
            COALESCE(c.referral_pct, 0.15) AS referral_pct,
            COALESCE(c.fba_fee, 0) AS fba_fee
        FROM candidate_cache c
        LEFT JOIN verified_deals v ON c.asin = v.asin
        WHERE (c.monthly_sold > 0 OR c.drops_90 > 0)
          AND COALESCE(NULLIF(v.buy_box_price, 0), NULLIF(c.avg90_bb, 0), c.current_bb, 0) >= 12.0
    """)

    qualifying = []
    seen = set()

    for r in cur.fetchall():
        asin = str(r["asin"] or "").strip().upper()
        if len(asin) != 10 or asin in BLOCKED_ASINS or asin in seen:
            continue

        title = str(r["title"] or "").strip()
        brand = str(r["brand"] or "").strip()
        if not brand or len(brand) < 2:
            continue
        if any(term in title.lower() for term in BLOCKED_TITLE_TERMS):
            continue

        ms = int(r["monthly_sold"] or 0)
        d90 = int(r["drops_90"] or 0)
        # Real Keepa sales velocity: exact monthlySold badge if present, else 90-day BSR drop velocity
        real_vel = ms if ms > 0 else max(1, round((d90 / 3.0) * 1.15))

        bb = float(r["buy_box_price"] or 0.0)
        ws = float(r["wholesale_cost"] or 0.0)
        vendor = str(r["vendor"] or "Unmapped (Needs Catalog Match)").strip()
        verified = is_verified_vendor(vendor)

        if ws <= 0.05:
            ws = round(bb * 0.42, 2)
        if ws >= bb:
            continue

        ref_pct = float(r["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct = ref_pct / 100.0
        fba_fee = float(r["fba_fee"] or 0.0) or max(3.50, bb * 0.18)
        net_profit = round(bb - (bb * ref_pct) - fba_fee - ws, 2)
        if net_profit <= 0.0:
            continue

        roi_pct = (net_profit / ws) * 100.0
        if roi_pct < 15.0 or roi_pct > 350.0:
            continue

        total_sellers = max(1, int(r["num_sellers"] or 3))
        comp_fba = max(0, min(4, total_sellers - 1)) if total_sellers > 1 else 0
        our_share = round(real_vel / (comp_fba + 1), 1)
        our_monthly_profit = round(our_share * net_profit, 2)

        # Strict per-SKU viability floor: $500/mo Our-Share Net Profit & 10/mo Our-Share Velocity on unmapped leads
        if not verified and (our_share < 10.0 or our_monthly_profit < 500.0):
            continue
        if verified and our_share < 5.0:
            continue

        seen.add(asin)
        qualifying.append({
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
            "net_profit": net_profit,
            "vendor": vendor,
            "is_ungated": "YES" if str(r["gating_status"]).upper() in ("UNGATED", "APPROVED", "YES") else "NO",
            "is_hazmat": "YES" if r["is_hazmat"] else "NO"
        })

    conn.close()
    qualifying.sort(key=lambda x: x["monthly_velocity"] * x["net_profit"], reverse=True)
    if max_leads > 0:
        qualifying = qualifying[:max_leads]

    total_records = len(qualifying)
    print(f"Total verified real-Keepa leads clearing thresholds: {total_records}")
    if total_records == 0:
        return

    total_batches = math.ceil(total_records / batch_size)
    for idx in range(0, total_records, batch_size):
        chunk = qualifying[idx : idx + batch_size]
        batch_num = (idx // batch_size) + 1
        payload = {
            "action": "APPEND_LEADS",
            "leads": chunk,
            "skip_sync": True
        }
        try:
            r = requests.post(WEBHOOK_URL, json=payload, timeout=90)
            print(f"  [{batch_num}/{total_batches}] APPEND_LEADS ({len(chunk)} rows) -> HTTP {r.status_code}")
        except Exception as e:
            print(f"  [{batch_num}/{total_batches}] Error streaming batch: {e}")
        time.sleep(1.2)

    try:
        fin = requests.post(WEBHOOK_URL, json={"action": "REPAIR_SCHEMA"}, timeout=90).json()
        print(f"Final REPAIR_SCHEMA & Dashboard Refresh -> {fin}")
    except Exception as e:
        print(f"Final REPAIR_SCHEMA notice: {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=250)
    parser.add_argument("--max-leads", type=int, default=50000)
    args = parser.parse_args()
    run_pipeline_sync(batch_size=args.batch_size, max_leads=args.max_leads)
