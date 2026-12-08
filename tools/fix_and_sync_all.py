#!/usr/bin/env python3
"""
MRO Wholesale Pipeline — Full Database & Google Sheet Sync (v20.29)
Schema-adaptive sync for BOTH catalog-matched deals AND unmapped/gated/ungated
prospecting leads while enforcing IP blocklists, Hazmat, 50 lb FBA limits,
and Amazon-dominance shields.
"""

import json
import math
import os
import re
import sqlite3
import time
import urllib.error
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

BATCH_SIZE = 250
MAX_PARCEL_WEIGHT_LBS = 50.0
MIN_BUY_BOX = 12.0
MIN_MONTHLY_VELOCITY = 5

BLOCKED_STATUSES = {
    "REJECTED",
    "IP_BLOCKED",
    "HAZMAT",
    "AMAZON_DOMINATED",
    "BLOCKED",
    "DEAD",
    "SKIP",
}


def resolve_webhook_url() -> str:
    # 1. Check active environment variables first
    for key in WEBHOOK_ENV_KEYS:
        val = os.environ.get(key, "").strip()
        if val.startswith("http"):
            return val
    for k, v in os.environ.items():
        if "script.google.com" in str(v):
            return str(v).strip()

    # 2. Check .env files
    for env_path in ENV_FILES:
        if env_path.exists():
            for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                if "script.google.com" in line and "=" in line:
                    _, val = line.split("=", 1)
                    val = val.strip().strip('"').strip("'")
                    if val.startswith("http"):
                        return val

    # 3. Fallback: scan /app for any configured script.google.com exec URL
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
    if not b_up:
        return False
    if b_up in blocked_brands:
        return True
    return any(len(rb) >= 5 and rb in b_up for rb in blocked_brands)


def first_val(row: dict, keys: tuple[str, ...], default=None):
    for k in keys:
        if k in row and row[k] is not None and row[k] != "":
            return row[k]
    return default


def to_float(val, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(str(val).replace("$", "").replace(",", "").strip())
    except Exception:
        return default


def to_int(val, default: int = 0) -> int:
    try:
        if val is None or val == "":
            return default
        return int(float(str(val).replace(",", "").strip()))
    except Exception:
        return default


def normalize_gating(raw_gate: str, raw_status: str) -> str:
    g = f"{raw_gate or ''} {raw_status or ''}".upper()
    if any(tok in g for tok in ("UNGATED", "ELIGIBLE", "APPROVED", "OPEN")):
        return "UNGATED"
    return "NEEDS UNGATING"


def collect_all_pipeline_leads() -> list[dict]:
    if not DB_PATH.exists():
        raise FileNotFoundError(f"Database not found at {DB_PATH}")

    blocked_brands = load_blocked_brands()
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    tables = {
        r["name"]
        for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    merged_by_asin: dict[str, dict] = {}

    # 1. Load candidate_cache (all discovered ASINs: mapped or unmapped, gated or ungated)
    if "candidate_cache" in tables:
        for row in cur.execute("SELECT * FROM candidate_cache").fetchall():
            d = dict(row)
            asin = str(d.get("asin") or "").strip().upper()
            if asin:
                merged_by_asin[asin] = {**d, "_source": "candidate_cache"}

    # 2. Overlay verified_deals (catalog-matched items with exact vendor COGS)
    if "verified_deals" in tables:
        for row in cur.execute("SELECT * FROM verified_deals").fetchall():
            d = dict(row)
            asin = str(d.get("asin") or "").strip().upper()
            if asin:
                prev = merged_by_asin.get(asin, {})
                overlay = {k: v for k, v in d.items() if v is not None and v != ""}
                merged_by_asin[asin] = {**prev, **overlay, "_source": "verified_deals"}

    conn.close()

    leads: list[dict] = []
    for asin, r in merged_by_asin.items():
        status = str(first_val(r, ("status", "pipeline_status", "lead_status"), "")).upper().strip()
        if status in BLOCKED_STATUSES:
            continue

        brand = str(first_val(r, ("brand", "manufacturer", "brand_name"), "Unknown")).strip()
        if is_brand_blocked(brand, blocked_brands):
            continue

        bb = to_float(first_val(r, ("buy_box_price", "current_bb", "buy_box", "price"), 0.0))
        vel = to_int(first_val(r, ("monthly_sold", "monthly_velocity", "estimated_monthly_sales", "velocity"), 0))
        wt = to_float(first_val(r, ("weight_lbs", "item_weight", "package_weight_lbs", "weight"), 0.0))
        sellers = to_int(first_val(r, ("num_sellers", "total_sellers", "offer_count", "sellers"), 0))
        fba_sellers = to_int(first_val(r, ("fba_sellers", "num_fba_sellers"), 0))
        bsr = to_int(first_val(r, ("sales_rank", "bsr", "rank"), 0))

        # Enforce 50 lb FBA parcel cap & minimum viable Buy Box / demand
        if wt > MAX_PARCEL_WEIGHT_LBS:
            continue
        if bb < MIN_BUY_BOX or vel < MIN_MONTHLY_VELOCITY:
            continue

        vendor = str(
            first_val(r, ("matched_vendor", "supplier_name", "vendor", "distributor"), "")
        ).strip()
        if not vendor:
            vendor = "Unmapped (Needs Catalog Match)"

        unit_cost = to_float(first_val(r, ("vendor_unit_cost", "unit_cost", "cost", "wholesale_cost"), 0.0))
        net_profit = to_float(first_val(r, ("net_profit", "profit", "estimated_profit"), 0.0))
        roi_pct = to_float(first_val(r, ("roi_pct", "roi", "margin_roi"), 0.0))

        # Estimate wholesale opportunity metrics for unmapped prospecting leads
        if unit_cost <= 0 and bb > 0:
            est_cost = round(bb * 0.42, 2)
            est_fees = round(bb * 0.33, 2)
            net_profit = round(max(0.0, bb - est_cost - est_fees), 2)
            roi_pct = round((net_profit / est_cost) * 100.0, 1) if est_cost > 0 else 0.0
            unit_cost = est_cost

        est_share_units = max(1, round(vel / max(1, sellers + 1)))
        monthly_profit_pool = round(net_profit * est_share_units, 2)
        raw_gate = str(first_val(r, ("gating_status", "gate_status", "ungated_status", "eligibility"), ""))
        gating = normalize_gating(raw_gate, status)
        title = str(first_val(r, ("title", "product_title", "item_name"), ""))[:140]

        leads.append({
            "asin": asin,
            "brand": brand,
            "title": title,
            "vendor": vendor,
            "supplier": vendor,
            "gating_status": gating,
            "gating": gating,
            "status": status or ("VERIFIED" if vendor != "Unmapped (Needs Catalog Match)" else "UNMAPPED_PROSPECT"),
            "buy_box": round(bb, 2),
            "buy_box_price": round(bb, 2),
            "unit_cost": round(unit_cost, 2),
            "net_profit": round(net_profit, 2),
            "roi_pct": round(roi_pct, 1),
            "roi": round(roi_pct, 1),
            "monthly_sold": vel,
            "est_share_units": est_share_units,
            "monthly_profit_pool": monthly_profit_pool,
            "sellers": sellers,
            "fba_sellers": fba_sellers,
            "weight_lbs": round(wt, 2),
            "bsr": bsr,
        })

    leads.sort(key=lambda x: (x["monthly_profit_pool"], x["monthly_sold"]), reverse=True)
    return leads


def build_brand_matrix(leads: list[dict]) -> list[dict]:
    by_brand: dict[str, dict] = {}
    for x in leads:
        b = x["brand"]
        entry = by_brand.setdefault(b, {
            "brand": b,
            "primary_vendor": x["vendor"],
            "gating_status": x["gating_status"],
            "lead_count": 0,
            "top_asin": x["asin"],
            "top_profit_pool": -1.0,
            "total_monthly_velocity": 0,
            "total_est_share_units": 0,
            "total_monthly_profit_pool": 0.0,
            "roi_sum": 0.0,
            "net_sum": 0.0,
        })
        entry["lead_count"] += 1
        entry["total_monthly_velocity"] += x["monthly_sold"]
        entry["total_est_share_units"] += x["est_share_units"]
        entry["total_monthly_profit_pool"] = round(entry["total_monthly_profit_pool"] + x["monthly_profit_pool"], 2)
        entry["roi_sum"] += x["roi_pct"]
        entry["net_sum"] += x["net_profit"]
        if x["vendor"] != "Unmapped (Needs Catalog Match)":
            entry["primary_vendor"] = x["vendor"]
        if x["gating_status"] == "UNGATED":
            entry["gating_status"] = "UNGATED"
        if x["monthly_profit_pool"] > entry["top_profit_pool"]:
            entry["top_profit_pool"] = x["monthly_profit_pool"]
            entry["top_asin"] = x["asin"]

    matrix = []
    for _, e in by_brand.items():
        cnt = max(1, e["lead_count"])
        matrix.append({
            "brand": e["brand"],
            "primary_vendor": e["primary_vendor"],
            "gating_status": e["gating_status"],
            "active_leads": e["lead_count"],
            "top_asin": e["top_asin"],
            "brand_velocity": e["total_monthly_velocity"],
            "est_share_units": e["total_est_share_units"],
            "monthly_profit_pool": e["total_monthly_profit_pool"],
            "avg_roi_pct": round(e["roi_sum"] / cnt, 1),
            "avg_net_profit": round(e["net_sum"] / cnt, 2),
        })

    matrix.sort(key=lambda x: x["monthly_profit_pool"], reverse=True)
    for idx, row in enumerate(matrix, 1):
        row["rank"] = idx
    return matrix


def push_to_google_sheets(leads: list[dict], brand_matrix: list[dict]) -> None:
    webhook_url = resolve_webhook_url()
    if not webhook_url:
        raise RuntimeError(
            "No Google Apps Script webhook URL found in env vars "
            f"{WEBHOOK_ENV_KEYS} or /app files."
        )

    total_batches = max(1, math.ceil(len(leads) / BATCH_SIZE))
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    print(f"[SYNC] Pushing {len(leads)} leads & {len(brand_matrix)} brands across {total_batches} batches...")

    for b_idx in range(total_batches):
        chunk = leads[b_idx * BATCH_SIZE : (b_idx + 1) * BATCH_SIZE]
        payload = {
            "action": "sync_pipeline",
            "mode": "replace" if b_idx == 0 else "append",
            "batch": b_idx + 1,
            "total_batches": total_batches,
            "updated_at": ts,
            "leads": chunk,
            "rows": chunk,
            "brand_matrix": brand_matrix if b_idx == 0 else [],
        }
        req = urllib.request.Request(
            webhook_url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                body = resp.read().decode("utf-8", errors="ignore")[:200]
                print(f"  Batch {b_idx + 1}/{total_batches} -> HTTP {resp.status} ({len(chunk)} rows) | {body}")
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="ignore")[:300]
            raise RuntimeError(f"Webhook HTTP {e.code} on batch {b_idx + 1}: {err_body}") from e
        time.sleep(0.4)


if __name__ == "__main__":
    all_leads = collect_all_pipeline_leads()
    matrix = build_brand_matrix(all_leads)
    push_to_google_sheets(all_leads, matrix)
    print(f"[DONE] Synced {len(all_leads)} total leads and {len(matrix)} brands.")
