#!/usr/bin/env python3
"""
MRO Wholesale Pipeline — Schema-Exact 33-Column (A:AG) Google Sheet Sync (v20.32)
Syncs all catalog-matched deals AND active unmapped/gated/ungated prospecting leads
(~8,000-12,000 real leads) without Apps Script timeouts.
"""

import json
import math
import os
import re
import socket
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path("/app/data/hunter_engine.db")
BLOCKLIST_PATHS = [
    Path("/app/data/ip_blocklist.json"),
    Path("/app/data/ip_blacklist.json"),
    Path("/app/data/restricted_brands.json"),
]
ENV_FILES = [Path("/app/.env"), Path("/app/data/.env")]
WEBHOOK_ENV_KEYS = (
    "GOOGLE_SHEETS_WEBHOOK_URL",
    "GSHEET_WEBHOOK_URL",
    "SHEETS_WEBHOOK_URL",
    "GOOGLE_SCRIPT_URL",
    "APPS_SCRIPT_URL",
    "WEBHOOK_URL",
)

BATCH_SIZE = 500
BRAND_BATCH_SIZE = 500
HTTP_TIMEOUT_SEC = 180
MAX_RETRIES = 3
MAX_PARCEL_WEIGHT_LBS = 50.0
MIN_BUY_BOX = 12.0
MAX_PROSPECT_BSR = 250000
MAX_TOTAL_SYNC_ROWS = 12000
TARGET_MIN_ROI = 0.40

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

SOURCING_HEADERS = [
    "ASIN",
    "Title",
    "Brand",
    "Pack Qty",
    "Category",
    "BSR",
    "Monthly Velocity",
    "Deal Rating (1-100)",
    "Target Prime Price",
    "Max Allowable Buy Cost",
    "Expected ROI Per Item (%)",
    "Suggested Order Size (45-Day Supply)",
    "Expected Profit per $1",
    "Expected Profit on Order ($)",
    "Suggested Wholesalers",
    "Search Query / Direct Links",
    "S&S Fit",
    "Verified Buy Cost",
    "Selected Vendor",
    "Sourcing Notes",
    "Status",
    "Raw Unit Cost",
    "Leg 1 Freight",
    "Prep & Packaging",
    "Leg 2 Freight",
    "Amazon Inbound Placement Fee",
    "Total Landed Logistics Cost",
    "Total Landed Cost",
    "True Net Profit",
    "Landed ROI",
    "Seller Central Gating Link",
    "1-Click Request Approval Link",
    "Sourcing Confidence",
]


def resolve_webhook_url() -> str:
    for key in WEBHOOK_ENV_KEYS:
        val = os.environ.get(key, "").strip()
        if val.startswith("http"):
            return val
    for _, v in os.environ.items():
        if "script.google.com" in str(v):
            return str(v).strip()
    for env_path in ENV_FILES:
        if env_path.exists():
            for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                if "script.google.com" in line and "=" in line:
                    _, val = line.split("=", 1)
                    val = val.strip().strip('"').strip("'")
                    if val.startswith("http"):
                        return val
    for cfg in Path("/app").rglob("*.py"):
        if cfg.name == Path(__file__).name or "venv" in str(cfg):
            continue
        try:
            txt = cfg.read_text(encoding="utf-8", errors="ignore")
            m = re.search(r"https://script\.google\.com/macros/s/[A-Za-z0-9_-]+/exec", txt)
            if m:
                return m.group(0)
        except Exception:
            continue
    return ""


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


def estimate_amazon_fees(price: float, weight_lbs: float) -> float:
    if price <= 0:
        return 0.0
    referral = round(price * 0.15, 2)
    wt = max(0.5, weight_lbs)
    if wt <= 1.0:
        fba = 3.86
    elif wt <= 2.0:
        fba = 4.75
    elif wt <= 3.0:
        fba = 5.40
    else:
        fba = round(5.40 + (wt - 3.0) * 0.40, 2)
    return round(referral + fba, 2)


def compute_deal_rating(vel: int, roi_pct: float, sellers: int, fba_sellers: int, is_ungated: bool) -> int:
    score = 40
    score += min(25, int(vel / 8))
    score += min(20, int(roi_pct / 6))
    if fba_sellers == 0 and sellers > 0:
        score += 10
    elif 0 < sellers <= 8:
        score += 5
    if is_ungated:
        score += 5
    return max(1, min(100, score))


def normalize_status(raw_gate: str, raw_status: str, has_verified_cost: bool) -> tuple[str, bool]:
    combined = f"{raw_gate or ''} {raw_status or ''}".upper()
    is_ungated = any(tok in combined for tok in ("UNGATED", "ELIGIBLE", "APPROVED", "OPEN"))
    if has_verified_cost and is_ungated:
        return "READY - UNGATED", True
    if has_verified_cost:
        return "MAPPED - NEEDS UNGATING", False
    if is_ungated:
        return "UNGATED - NEEDS SOURCING", True
    return "NEEDS UNGATING", False


def collect_active_leads() -> tuple[list[dict], list[list]]:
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
        rows = cur.execute(f"SELECT * FROM {tbl}").fetchall()
        for row in rows:
            d = dict(row)
            asin = str(d.get("asin") or d.get("ASIN") or "").strip().upper()
            if not asin or len(asin) < 8:
                continue
            prev = merged_by_asin.get(asin, {})
            overlay = {k: v for k, v in d.items() if v is not None and v != ""}
            merged_by_asin[asin] = {**prev, **overlay, "_source": tbl}

    conn.close()

    dict_rows: list[dict] = []
    drop_counts = {"blocked_status": 0, "blocked_brand": 0, "over_50lb": 0, "low_bb_or_unhydrated": 0}

    for asin, r in merged_by_asin.items():
        raw_status = str(first_val(r, ("status", "pipeline_status", "lead_status", "state"), "")).upper().strip()
        if raw_status in BLOCKED_STATUSES:
            drop_counts["blocked_status"] += 1
            continue

        brand = str(first_val(r, ("brand", "manufacturer", "brand_name", "Brand"), "Unknown")).strip()
        if is_brand_blocked(brand, blocked_brands):
            drop_counts["blocked_brand"] += 1
            continue

        wt = to_float(first_val(r, ("weight_lbs", "item_weight", "package_weight_lbs", "weight"), 0.0))
        if wt > MAX_PARCEL_WEIGHT_LBS:
            drop_counts["over_50lb"] += 1
            continue

        bb = to_float(
            first_val(
                r,
                ("buy_box_price", "current_bb", "bb_price", "buy_box", "new_price", "price", "list_price", "Target Prime Price"),
                0.0,
            )
        )
        vel = to_int(
            first_val(
                r,
                ("monthly_sold", "monthly_velocity", "est_monthly_sales", "estimated_monthly_sales", "monthly_sales", "velocity", "drops_30", "Monthly Velocity"),
                0,
            )
        )
        bsr = to_int(first_val(r, ("sales_rank", "bsr", "rank", "BSR"), 0))
        title = str(first_val(r, ("title", "product_title", "item_name", "Title"), ""))[:140]

        vendor = str(
            first_val(r, ("matched_vendor", "supplier_name", "vendor", "distributor", "Selected Vendor"), "")
        ).strip()
        raw_unit_cost = to_float(first_val(r, ("vendor_unit_cost", "unit_cost", "cost", "wholesale_cost", "Raw Unit Cost"), 0.0))
        has_verified_cost = raw_unit_cost > 0 and bool(vendor)

        # Keep ALL verified deals + all active prospecting leads (BB >= $12 AND (vel >= 1 OR BSR <= 250k))
        has_active_demand = (vel >= 1) or (0 < bsr <= MAX_PROSPECT_BSR)
        if not has_verified_cost and (bb < MIN_BUY_BOX or not has_active_demand):
            drop_counts["low_bb_or_unhydrated"] += 1
            continue

        sellers = to_int(first_val(r, ("num_sellers", "total_sellers", "offer_count", "sellers"), 0))
        fba_sellers = to_int(first_val(r, ("fba_sellers", "num_fba_sellers"), 0))
        pack_qty = max(1, to_int(first_val(r, ("pack_count", "pack_qty", "item_package_quantity", "Pack Qty"), 1)))
        category = str(first_val(r, ("category", "product_group", "department", "Category"), "Industrial & Scientific")).strip()

        amz_fees = to_float(first_val(r, ("total_fees", "fba_fees"), 0.0))
        if amz_fees <= 0 and bb > 0:
            amz_fees = estimate_amazon_fees(bb, wt)

        max_allowable_buy = round(max(0.0, (bb - amz_fees) / (1.0 + TARGET_MIN_ROI)), 2) if bb > 0 else 0.0
        order_size_45d = max(10, math.ceil(vel * 1.5)) if vel > 0 else 10

        raw_gate = str(first_val(r, ("gating_status", "gate_status", "ungated_status", "eligibility", "Status"), ""))
        status_label, is_ungated = normalize_status(raw_gate, raw_status, has_verified_cost)

        if has_verified_cost:
            verified_buy_cost = round(raw_unit_cost * pack_qty, 2)
            leg1_freight = round(to_float(r.get("leg1_freight"), verified_buy_cost * 0.04), 2)
            prep_pkg = round(to_float(r.get("prep_cost"), 1.25 if pack_qty > 1 else 0.35), 2)
            leg2_freight = round(to_float(r.get("leg2_freight"), max(0.45, wt * 0.32)), 2)
            placement_fee = round(to_float(r.get("placement_fee"), 0.30), 2)
            total_logistics = round(leg1_freight + prep_pkg + leg2_freight + placement_fee, 2)
            total_landed = round(verified_buy_cost + total_logistics, 2)

            true_net = to_float(r.get("net_profit"), 0.0)
            if true_net <= 0 and bb > 0:
                true_net = round(bb - amz_fees - total_landed, 2)
            landed_roi = round((true_net / total_landed) * 100.0, 1) if total_landed > 0 else 0.0
            expected_roi = round(((bb - amz_fees - verified_buy_cost) / verified_buy_cost) * 100.0, 1) if (verified_buy_cost > 0 and bb > 0) else 0.0
            profit_per_dollar = round(true_net / total_landed, 2) if total_landed > 0 else 0.0
            profit_on_order = round(true_net * order_size_45d, 2)
            selected_vendor = vendor
            suggested_wholesalers = vendor
            confidence = "HIGH (Catalog Verified)"
            notes = f"Verified {vendor} match | {sellers} sellers ({fba_sellers} FBA)"
        else:
            verified_buy_cost = ""
            leg1_freight = ""
            prep_pkg = ""
            leg2_freight = ""
            placement_fee = ""
            total_logistics = ""
            total_landed = ""
            true_net = round(max(0.0, bb - amz_fees - max_allowable_buy), 2) if bb > 0 else 0.0
            expected_roi = round(TARGET_MIN_ROI * 100.0, 1) if bb > 0 else 0.0
            landed_roi = ""
            profit_per_dollar = round(true_net / max_allowable_buy, 2) if max_allowable_buy > 0 else 0.0
            profit_on_order = round(true_net * order_size_45d, 2)
            selected_vendor = ""
            suggested_wholesalers = f"{brand} Direct / MRO Distributors (MSC, Grainger, BCI)"
            confidence = "PROSPECT (Needs Quote)"
            notes = f"Unmapped Brand Lead | Target buy <= ${max_allowable_buy:.2f} | {sellers} sellers ({fba_sellers} FBA)"

        deal_rating = compute_deal_rating(vel, expected_roi, sellers, fba_sellers, is_ungated)
        q_str = urllib.parse.quote_plus(f"{brand} {title[:45]} wholesale")
        search_link = f"https://www.google.com/search?q={q_str}"
        gating_link = f"https://sellercentral.amazon.com/product-search/search?q={asin}"
        approval_link = f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}"
        sns_fit = "Yes" if (0 < bb <= 50.0 and vel >= 30 and wt <= 5.0) else "No"

        dict_rows.append({
            "ASIN": asin,
            "Title": title,
            "Brand": brand,
            "Pack Qty": pack_qty,
            "Category": category,
            "BSR": bsr if bsr > 0 else "",
            "Monthly Velocity": vel,
            "Deal Rating (1-100)": deal_rating,
            "Target Prime Price": round(bb, 2) if bb > 0 else "",
            "Max Allowable Buy Cost": max_allowable_buy if bb > 0 else "",
            "Expected ROI Per Item (%)": expected_roi if bb > 0 else "",
            "Suggested Order Size (45-Day Supply)": order_size_45d,
            "Expected Profit per $1": profit_per_dollar if bb > 0 else "",
            "Expected Profit on Order ($)": profit_on_order if bb > 0 else "",
            "Suggested Wholesalers": suggested_wholesalers,
            "Search Query / Direct Links": search_link,
            "S&S Fit": sns_fit,
            "Verified Buy Cost": verified_buy_cost,
            "Selected Vendor": selected_vendor,
            "Sourcing Notes": notes,
            "Status": status_label,
            "Raw Unit Cost": round(raw_unit_cost, 2) if has_verified_cost else "",
            "Leg 1 Freight": leg1_freight,
            "Prep & Packaging": prep_pkg,
            "Leg 2 Freight": leg2_freight,
            "Amazon Inbound Placement Fee": placement_fee,
            "Total Landed Logistics Cost": total_logistics,
            "Total Landed Cost": total_landed,
            "True Net Profit": true_net if bb > 0 else "",
            "Landed ROI": landed_roi,
            "Seller Central Gating Link": gating_link,
            "1-Click Request Approval Link": approval_link,
            "Sourcing Confidence": confidence,
            "_sellers": sellers,
            "_fba_sellers": fba_sellers,
            "_is_ungated": is_ungated,
            "_has_verified": has_verified_cost,
        })

    dict_rows.sort(
        key=lambda x: (
            1 if x["_has_verified"] else 0,
            x["Deal Rating (1-100)"],
            to_float(x["Expected Profit on Order ($)"], 0.0),
            x["Monthly Velocity"],
        ),
        reverse=True,
    )

    if len(dict_rows) > MAX_TOTAL_SYNC_ROWS:
        dict_rows = dict_rows[:MAX_TOTAL_SYNC_ROWS]

    print(f"[FILTER] Syncing {len(dict_rows)} active leads | Dropped: {drop_counts}")
    matrix_2d = [[r[h] for h in SOURCING_HEADERS] for r in dict_rows]
    return dict_rows, matrix_2d


def build_cross_tab_rollups(dict_rows: list[dict]) -> tuple[list[list], list[list]]:
    by_brand: dict[str, dict] = {}
    by_dist: dict[str, dict] = {}

    for r in dict_rows:
        b = r["Brand"]
        dist = r["Selected Vendor"] if r["_has_verified"] else "Unmapped (Needs Catalog Match)"
        vel = r["Monthly Velocity"]
        sellers = max(1, r["_sellers"])
        share_units = max(1, round(vel / (sellers + 1))) if vel > 0 else 0
        net = to_float(r["True Net Profit"], 0.0)
        pool = round(net * share_units, 2)
        roi = to_float(r["Landed ROI"] if r["Landed ROI"] != "" else r["Expected ROI Per Item (%)"], 0.0)

        be = by_brand.setdefault(b, {
            "brand": b,
            "distributor": dist,
            "leads": 0,
            "elite": 0,
            "zero_fba": 0,
            "multipack": 0,
            "top_asin": r["ASIN"],
            "top_pool": -1.0,
            "vel": 0,
            "share": 0,
            "pool": 0.0,
            "roi_sum": 0.0,
            "net_sum": 0.0,
            "ungated": False,
        })
        be["leads"] += 1
        if r["Deal Rating (1-100)"] >= 80:
            be["elite"] += 1
        if r["_fba_sellers"] == 0 and r["_sellers"] > 0:
            be["zero_fba"] += 1
        if r["Pack Qty"] > 1:
            be["multipack"] += 1
        if r["_has_verified"]:
            be["distributor"] = dist
        if r["_is_ungated"]:
            be["ungated"] = True
        if pool > be["top_pool"]:
            be["top_pool"] = pool
            be["top_asin"] = r["ASIN"]
        be["vel"] += vel
        be["share"] += share_units
        be["pool"] = round(be["pool"] + pool, 2)
        be["roi_sum"] += roi
        be["net_sum"] += net

        de = by_dist.setdefault(dist, {"dist": dist, "brands": set(), "leads": 0, "vel": 0, "pool": 0.0})
        de["brands"].add(b)
        de["leads"] += 1
        de["vel"] += vel
        de["pool"] = round(de["pool"] + pool, 2)

    sorted_brands = sorted(by_brand.values(), key=lambda x: (x["leads"], x["pool"]), reverse=True)
    brand_rows_2d = []
    for idx, e in enumerate(sorted_brands, 1):
        cnt = max(1, e["leads"])
        brand_rows_2d.append([
            idx,
            e["brand"],
            e["distributor"],
            "UNGATED" if e["ungated"] else "NEEDS UNGATING",
            e["leads"],
            e["elite"],
            e["zero_fba"],
            e["multipack"],
            e["top_asin"],
            e["vel"],
            e["share"],
            e["pool"],
            round(e["roi_sum"] / cnt, 1),
            round(e["net_sum"] / cnt, 2),
            "Active Outreach" if "Unmapped" in e["distributor"] else "Catalog Mapped",
        ])

    sorted_dists = sorted(by_dist.values(), key=lambda x: (x["leads"], x["pool"]), reverse=True)
    dist_rows_2d = [
        [idx, d["dist"], len(d["brands"]), d["leads"], d["vel"], d["pool"]]
        for idx, d in enumerate(sorted_dists, 1)
    ]
    return brand_rows_2d, dist_rows_2d


def post_with_retry(webhook_url: str, payload: dict, label: str) -> None:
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
                body = resp.read().decode("utf-8", errors="ignore")[:160]
                print(f"  {label} -> HTTP {resp.status} | {body}")
                return
        except (TimeoutError, socket.timeout, urllib.error.URLError, urllib.error.HTTPError) as e:
            print(f"  [RETRY {attempt}/{MAX_RETRIES}] {label} failed: {e}")
            if attempt == MAX_RETRIES:
                raise
            time.sleep(3.0 * attempt)


def push_to_google_sheets(dict_rows: list[dict], matrix_2d: list[list], brand_2d: list[list], dist_2d: list[list]) -> None:
    webhook_url = resolve_webhook_url()
    if not webhook_url:
        raise RuntimeError(f"No Google Apps Script webhook URL found in {WEBHOOK_ENV_KEYS} or /app.")

    clean_dicts = [{h: r[h] for h in SOURCING_HEADERS} for r in dict_rows]
    total_batches = max(1, math.ceil(len(clean_dicts) / BATCH_SIZE))
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    print(f"[SYNC] Pushing {len(clean_dicts)} schema-aligned 33-col rows across {total_batches} batches...")

    # 1. Push Sourcing & Buy List batches (without heavy brand_matrix payload on batch 1 to prevent timeout)
    for b_idx in range(total_batches):
        s_idx = b_idx * BATCH_SIZE
        e_idx = (b_idx + 1) * BATCH_SIZE
        payload = {
            "action": "sync_pipeline",
            "mode": "replace" if b_idx == 0 else "append",
            "batch": b_idx + 1,
            "total_batches": total_batches,
            "updated_at": ts,
            "headers": SOURCING_HEADERS,
            "leads": clean_dicts[s_idx:e_idx],
            "rows": clean_dicts[s_idx:e_idx],
            "values_2d": matrix_2d[s_idx:e_idx],
            "brand_matrix": [],
            "distributor_breakdown": dist_2d if b_idx == 0 else [],
        }
        post_with_retry(webhook_url, payload, f"Leads Batch {b_idx + 1}/{total_batches} ({len(clean_dicts[s_idx:e_idx])} rows)")
        time.sleep(0.8)

    # 2. Push Brand Opportunity Matrix separately in chunks so Apps Script never exceeds execution limit
    total_brand_batches = max(1, math.ceil(len(brand_2d) / BRAND_BATCH_SIZE))
    for bb_idx in range(total_brand_batches):
        bs = bb_idx * BRAND_BATCH_SIZE
        be = (bb_idx + 1) * BRAND_BATCH_SIZE
        brand_payload = {
            "action": "sync_brand_matrix",
            "mode": "replace" if bb_idx == 0 else "append",
            "batch": bb_idx + 1,
            "total_batches": total_brand_batches,
            "updated_at": ts,
            "leads": [],
            "rows": [],
            "values_2d": [],
            "brand_matrix": brand_2d[bs:be],
            "distributor_breakdown": [],
        }
        post_with_retry(webhook_url, brand_payload, f"Brand Matrix Batch {bb_idx + 1}/{total_brand_batches} ({len(brand_2d[bs:be])} brands)")
        time.sleep(0.6)


if __name__ == "__main__":
    d_rows, m_2d = collect_active_leads()
    b_2d, dist_2d = build_cross_tab_rollups(d_rows)
    push_to_google_sheets(d_rows, m_2d, b_2d, dist_2d)
    print(f"[DONE] Synced {len(d_rows)} 33-col rows, {len(b_2d)} brands, and {len(dist_2d)} distributors.")
