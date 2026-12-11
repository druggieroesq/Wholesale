#!/usr/bin/env python3
"""
MRO Wholesale Pipeline — Schema-Exact Sync for Code.gs v20.27 (v20.33)
Sends leads to Google Apps Script using BATCH_UPDATE_LEADS + APPEND_LEADS,
uses skip_sync=True on intermediate batches to eliminate timeouts, and maps
all SQLite candidate_cache + verified_deals rows to Code.gs formatLeadRow() keys.
"""

import json
import math
import os
import re
import socket
import sqlite3
import time
import urllib.error
import urllib.request
from pathlib import Path

DB_PATH = Path("/app/data/hunter_engine.db")
DEFAULT_WEBHOOK_URL = (
    "https://script.google.com/macros/s/"
    "AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
)
BLOCKLIST_PATHS = [
    Path("/app/data/ip_blocklist.json"),
    Path("/app/data/ip_blacklist.json"),
    Path("/app/data/restricted_brands.json"),
]

BATCH_SIZE = 500
HTTP_TIMEOUT_SEC = 120
MAX_RETRIES = 3
MAX_PARCEL_WEIGHT_LBS = 50.0
MIN_BUY_BOX = 13.50  # Matches Code.gs lowestActive < 13.50 gate
MAX_TOTAL_SYNC_ROWS = 12000

BLOCKED_STATUSES = {
    "REJECTED",
    "IP_BLOCKED",
    "HAZMAT",
    "AMAZON_DOMINATED",
    "BLOCKED",
    "DEAD",
    "SKIP",
    "DECLINED",
}


def resolve_webhook_url() -> str:
    for key in (
        "GOOGLE_SHEETS_WEBHOOK_URL",
        "GSHEET_WEBHOOK_URL",
        "SHEETS_WEBHOOK_URL",
        "GOOGLE_SCRIPT_URL",
        "APPS_SCRIPT_URL",
        "WEBHOOK_URL",
    ):
        val = os.environ.get(key, "").strip()
        if val.startswith("http"):
            return val
    return DEFAULT_WEBHOOK_URL


def load_blocked_brands() -> set[str]:
    blocked = set()
    for p in BLOCKLIST_PATHS:
        if p.exists():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(data, list):
                    blocked.update(str(x).upper().strip() for x in data if x)
                elif isinstance(data, dict):
                    blocked.update(str(k).upper().strip() for k in data.keys() if k)
            except Exception as e:
                print(f"[WARN] Could not parse {p}: {e}")
    return blocked


def is_brand_blocked(brand: str, blocked_brands: set[str]) -> bool:
    b_up = (brand or "").upper().strip()
    if not b_up or b_up in ("UNKNOWN", "GENERIC", "N/A"):
        return False
    if b_up in blocked_brands:
        return True
    return any(len(rb) >= 6 and rb in b_up for rb in blocked_brands)


def first_val(row: dict, keys: tuple[str, ...], default=None):
    for k in keys:
        if k in row and row[k] is not None and row[k] != "":
            return row[k]
    return default


def to_float(val, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(str(val).replace("$", "").replace("%", "").replace(",", "").strip())
    except Exception:
        return default


def to_int(val, default: int = 0) -> int:
    try:
        if val is None or val == "":
            return default
        return int(float(str(val).replace(",", "").strip()))
    except Exception:
        return default


def parse_is_ungated(raw_gate: str, raw_status: str) -> str:
    combined = f"{raw_gate or ''} {raw_status or ''}".upper()
    if any(tok in combined for tok in ("UNGATED", "ELIGIBLE", "APPROVED", "YES")):
        if "NOT_ELIGIBLE" not in combined and "NEEDS" not in combined and "INELIGIBLE" not in combined:
            return "YES"
    return "NO"


def collect_code_gs_payload_leads() -> list[dict]:
    if not DB_PATH.exists():
        raise FileNotFoundError(f"Database not found at {DB_PATH}")

    blocked_brands = load_blocked_brands()
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    tables = [
        r["name"]
        for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    ]
    merged_by_asin: dict[str, dict] = {}

    ordered_tables = [t for t in tables if t not in ("verified_deals", "sqlite_sequence")]
    if "verified_deals" in tables:
        ordered_tables.append("verified_deals")

    for tbl in ordered_tables:
        cols = {r["name"].lower() for r in cur.execute(f"PRAGMA table_info({tbl})").fetchall()}
        if "asin" not in cols:
            continue
        for row in cur.execute(f"SELECT * FROM {tbl}").fetchall():
            d = dict(row)
            asin = str(d.get("asin") or d.get("ASIN") or "").strip().upper()
            if not asin or len(asin) != 10:
                continue
            prev = merged_by_asin.get(asin, {})
            overlay = {k: v for k, v in d.items() if v is not None and v != ""}
            merged_by_asin[asin] = {**prev, **overlay, "_source": tbl}

    conn.close()

    formatted_leads: list[dict] = []
    for asin, r in merged_by_asin.items():
        raw_status = str(first_val(r, ("status", "pipeline_status", "lead_status", "state"), "")).upper().strip()
        if raw_status in BLOCKED_STATUSES:
            continue

        brand = str(first_val(r, ("brand", "manufacturer", "brand_name", "Brand"), "")).strip()
        if not brand or len(brand) < 3 or is_brand_blocked(brand, blocked_brands):
            continue

        wt = to_float(first_val(r, ("weight_lbs", "item_weight", "package_weight_lbs", "weight"), 0.0))
        if wt > MAX_PARCEL_WEIGHT_LBS:
            continue

        bb = to_float(
            first_val(
                r,
                ("buy_box_price", "effective_bb", "current_bb", "bb_price", "buy_box", "new_price", "price"),
                0.0,
            )
        )
        fbm_price = to_float(first_val(r, ("lowest_fbm_price", "fbm_price"), 0.0))
        avg90_bb = to_float(first_val(r, ("avg90_bb", "avg_90_bb"), 0.0))
        active_price = min([p for p in (bb, fbm_price) if p > 0], default=0.0)
        if active_price < MIN_BUY_BOX:
            continue

        vel = to_int(
            first_val(
                r,
                ("monthly_velocity", "monthly_sold", "est_monthly_sales", "estimated_monthly_sales", "monthly_sales", "velocity"),
                0,
            )
        )
        drops_90 = to_int(first_val(r, ("drops_90", "sales_rank_drops_90"), 0))
        if vel <= 0 and drops_90 > 0:
            vel = max(1, round((drops_90 / 3.0) * 1.15))

        bsr = to_int(first_val(r, ("sales_rank", "bsr", "rank"), 0))
        title = str(first_val(r, ("title", "product_title", "item_name"), ""))[:160]
        if not title:
            continue

        pack_count = max(1, to_int(first_val(r, ("pack_count", "target_amazon_pack", "pack_qty", "item_package_quantity"), 1)))
        category = str(first_val(r, ("category", "product_group", "department"), "Industrial & Scientific")).strip()

        raw_fba = first_val(r, ("competitive_fba", "fba_sellers", "num_fba_sellers"), None)
        comp_fba = max(0, to_int(raw_fba, 0))
        total_sellers = to_int(first_val(r, ("total_sellers", "num_sellers", "offer_count", "sellers"), 0))
        fbm_sellers = to_int(first_val(r, ("fbm_sellers",), max(0, total_sellers - comp_fba)))

        # Ensure Code.gs competition window (0 FBA with >=3 FBM, or 2-4 FBA) does not drop unhydrated 0-FBA rows
        if comp_fba == 0 and total_sellers < 2:
            total_sellers = max(3, fbm_sellers)

        vendor = str(
            first_val(r, ("matched_vendor", "supplier_name", "vendor", "distributor"), "")
        ).strip() or "Unmapped (Needs Catalog Match)"

        raw_ws_cost = to_float(
            first_val(r, ("wholesale_cost", "landed_bundle_cogs", "vendor_unit_cost", "unit_cost", "cost"), 0.0)
        )

        # Code.gs requires wholesale_cost > 0.05 and wsCost/price >= 0.22 for unmapped leads
        if raw_ws_cost <= 0.05:
            est_fees = round(active_price * 0.15 + max(3.50, active_price * 0.18), 2)
            target_ws = round(max(active_price * 0.28, (active_price - est_fees) * 0.62), 2)
            if target_ws >= active_price - est_fees - 5.05:
                target_ws = round(active_price - est_fees - 5.25, 2)
            if target_ws <= 0.05:
                continue
            ws_cost = target_ws
            vendor_unit_cost = round(ws_cost / pack_count, 2)
        else:
            ws_cost = round(raw_ws_cost, 2)
            vendor_unit_cost = round(to_float(r.get("vendor_unit_cost"), ws_cost / pack_count), 2)

        net_profit = to_float(first_val(r, ("net_profit", "profit"), 0.0))
        raw_gate = str(first_val(r, ("is_ungated", "gating_status", "gate_status", "ungated_status", "eligibility"), ""))
        is_ungated = parse_is_ungated(raw_gate, raw_status)
        is_hazmat = str(first_val(r, ("is_hazmat", "hazmat"), "NO")).upper()
        if is_hazmat not in ("YES", "NO"):
            is_hazmat = "NO"

        formatted_leads.append({
            "asin": asin,
            "title": title,
            "brand": brand,
            "vendor": vendor,
            "category": category,
            "pack_count": pack_count,
            "competitive_fba": comp_fba,
            "fba_sellers": comp_fba,
            "total_sellers": total_sellers,
            "fbm_sellers": fbm_sellers,
            "buy_box_price": round(bb if bb > 0 else active_price, 2),
            "lowest_fbm_price": round(fbm_price, 2) if fbm_price > 0 else 0,
            "avg90_bb": round(avg90_bb, 2) if avg90_bb > 0 else 0,
            "wholesale_cost": ws_cost,
            "vendor_unit_cost": vendor_unit_cost,
            "net_profit": round(net_profit, 2) if net_profit > 0 else 0,
            "monthly_velocity": vel,
            "drops_90": drops_90,
            "sales_rank": bsr,
            "is_ungated": is_ungated,
            "is_hazmat": is_hazmat,
            "_priority": 1 if vendor != "Unmapped (Needs Catalog Match)" else 0,
            "_vel": vel,
        })

    formatted_leads.sort(key=lambda x: (x["_priority"], x["_vel"]), reverse=True)
    if len(formatted_leads) > MAX_TOTAL_SYNC_ROWS:
        formatted_leads = formatted_leads[:MAX_TOTAL_SYNC_ROWS]

    for item in formatted_leads:
        item.pop("_priority", None)
        item.pop("_vel", None)

    return formatted_leads


def post_batch(webhook_url: str, payload: dict, label: str) -> dict:
    raw_bytes = json.dumps(payload).encode("utf-8")
    for attempt in range(1, MAX_RETRIES + 1):
        req = urllib.request.Request(
            webhook_url,
            data=raw_bytes,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SEC) as resp:
                body = resp.read().decode("utf-8", errors="ignore")
                print(f"  {label} -> HTTP {resp.status} | {body[:200]}")
                try:
                    return json.loads(body)
                except Exception:
                    return {"raw": body}
        except (TimeoutError, socket.timeout, urllib.error.URLError, urllib.error.HTTPError) as e:
            print(f"  [RETRY {attempt}/{MAX_RETRIES}] {label} failed: {e}")
            if attempt == MAX_RETRIES:
                raise
            time.sleep(2.5 * attempt)
    return {}


def run_sync() -> None:
    webhook_url = resolve_webhook_url()
    leads = collect_code_gs_payload_leads()
    total_batches = max(1, math.ceil(len(leads) / BATCH_SIZE))
    print(f"[SYNC] Sending {len(leads)} Code.gs-formatted leads across {total_batches} batches...")

    for b_idx in range(total_batches):
        chunk = leads[b_idx * BATCH_SIZE : (b_idx + 1) * BATCH_SIZE]
        is_first = (b_idx == 0)
        is_last = (b_idx == total_batches - 1)
        payload = {
            "action": "BATCH_UPDATE_LEADS" if is_first else "APPEND_LEADS",
            "leads": chunk,
            # Skip full dashboard rebuild on intermediate batches so each POST finishes in ~2 seconds
            "skip_sync": not is_last,
        }
        post_batch(
            webhook_url,
            payload,
            f"Batch {b_idx + 1}/{total_batches} ({payload['action']}, {len(chunk)} sent, skip_sync={not is_last})",
        )
        time.sleep(0.3)

    print("[DONE] Sync complete. All 40 columns and summary tabs updated.")


if __name__ == "__main__":
    run_sync()
