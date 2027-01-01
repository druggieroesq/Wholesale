#!/usr/bin/env python3
"""
tools/fix_and_sync_all.py (v20.44 — Lock Timeout Retry + Excluded Vendor Shield + Word-Boundary Blocklist)
-----------------------------------------------------------------------------------------------------------
Sends catalog-verified leads (`verified_deals` with real distributor COGS) meeting inclusive
distributor-tab thresholds:
- Monthly velocity >= 30 units/mo (MIN_VERIFIED_VELOCITY)
- Net profit >= $2.50/unit (MIN_VERIFIED_NET_PROFIT)
- Your-share monthly profit pool >= $100.00/mo (MIN_VERIFIED_PROFIT_POOL)
- Standard parcel weight <= 10.0 lbs (except finalized PO rows)

Upgrades in v20.44:
- Adds automatic retry-with-backoff (`10s`, `20s`, `30s`) inside `post_batch()` when
  Google Apps Script returns HTTP 200 with `{"status":"error","message":"Lock timeout"}`.
- Preserves v20.43 upgrades: `load_dotenv(override=False)`, `ZORO`/`MIDLAND` exclusion,
  `WAWAK` and `WEINERS LTD` aliases, NFD word-boundary IP blocklist matching, WAL + 60s
  `busy_timeout`, `/tmp/sheet_webhook.lock`, and 75-row batching.
"""

import fcntl
import json
import math
import os
import re
import socket
import sqlite3
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Tuple

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = Path(os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db")))
DEFAULT_WEBHOOK_URL = (
    "https://script.google.com/macros/s/"
    "AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
)
BLOCKLIST_PATHS = [
    DATA_DIR / "ip_blocklist.json",
    DATA_DIR / "ip_blacklist.json",
    DATA_DIR / "restricted_brands.json",
    ROOT_DIR / "data" / "ip_blocklist.json",
]
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BATCH_SIZE = 75
HTTP_TIMEOUT_SEC = 180
MAX_RETRIES = 4
MAX_PARCEL_WEIGHT_LBS = 10.0
MIN_BUY_BOX = 13.50
MAX_TOTAL_SYNC_ROWS = 10500

ALLOWED_ACTIVE_STATUSES = {
    "ACTIVE",
    "QUALIFIED",
    "READY_TO_BUY",
    "READY FOR ORDER",
    "MANUAL_REVIEW",
    "LOW_CONFIDENCE",
    "PO #1 FINALIZED",
}

VENDOR_ALIASES = {
    "EEDISTRIBUTION": "EE DISTRIBUTION",
    "EE DISTRIBUTION": "EE DISTRIBUTION",
    "JB": "JB TOOLS",
    "JB TOOLS": "JB TOOLS",
    "FRONTIER": "FRONTIER CO-OP",
    "FRONTIER CO-OP": "FRONTIER CO-OP",
    "FRONTIER COOP": "FRONTIER CO-OP",
    "MARLO": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY SUPPLY": "MARLO BEAUTY SUPPLY",
    "MOTION": "MOTION INDUSTRIES",
    "MOTION INDUSTRIES": "MOTION INDUSTRIES",
    "GLOBAL": "GLOBAL INDUSTRIAL",
    "GLOBAL INDUSTRIAL": "GLOBAL INDUSTRIAL",
    "MSC": "MSC DIRECT",
    "MSC DIRECT": "MSC DIRECT",
    "ATLANTIC": "ATLANTIC SPICE",
    "ATLANTIC SPICE": "ATLANTIC SPICE",
    "LOLLICUP": "LOLLICUPSTORE",
    "LOLLICUPSTORE": "LOLLICUPSTORE",
    "PETEDGE": "PETEDGE",
    "IMPERIAL": "IMPERIAL DADE",
    "IMPERIAL DADE": "IMPERIAL DADE",
    "PRIME NATIONAL": "PRIME NATIONAL",
    "CLEARBRAND": "CLEARBRAND",
    "AFFIRMA": "AFFIRMA",
    "CONTARMARKET": "CONTARMARKET",
    "FASTENAL": "FASTENAL",
    "FERGUSON": "FERGUSON",
    "GRAINGER": "GRAINGER",
    "BCI": "BCI",
    "WAWAK": "WAWAK",
    "WEINERS": "WEINERS LTD",
    "WEINERSLTD": "WEINERS LTD",
    "WEINERS LTD": "WEINERS LTD",
}


def resolve_webhook_url() -> str:
    for key in (
        "GOOGLE_SHEETS_WEBHOOK_URL",
        "GSHEET_WEBHOOK_URL",
        "SHEETS_WEBHOOK_URL",
        "SHEET_WEBHOOK_URL",
        "GOOGLE_SCRIPT_URL",
        "APPS_SCRIPT_URL",
        "WEBHOOK_URL",
    ):
        val = os.environ.get(key, "").strip()
        if val.startswith("http"):
            return val
    return DEFAULT_WEBHOOK_URL


def normalize_vendor_name(vendor: str) -> str:
    if not vendor:
        return ""
    v = str(vendor).strip()
    if re.match(r"^GRAINGER\s*\(", v, re.I):
        return "GRAINGER"
    v_up = re.sub(r"\s+", " ", v.upper()).strip()
    if any(ex in v_up for ex in EXCLUDED_VENDORS):
        return ""
    return VENDOR_ALIASES.get(v_up, v)


def build_direct_vendor_url(vendor: str, mpn: str, upc: str, title: str, existing_url: str = "") -> str:
    if existing_url and existing_url.startswith("http"):
        return existing_url
    v_up = normalize_vendor_name(vendor).upper()
    q = urllib.parse.quote_plus((mpn or upc or title[:45] or "").strip())
    if not q:
        return ""
    if "GRAINGER" in v_up:
        return f"https://www.grainger.com/search?searchQuery={q}"
    if "FASTENAL" in v_up:
        return f"https://www.fastenal.com/product/all?term={q}"
    if "FERGUSON" in v_up:
        return f"https://www.ferguson.com/search/{q}"
    if "JB TOOLS" in v_up:
        return f"https://www.jbtools.com/search?q={q}"
    if "PETEDGE" in v_up:
        return f"https://www.petedge.com/catalogsearch/result/?q={q}"
    if "MARLO" in v_up:
        return f"https://www.marlobeauty.com/search?q={q}"
    if "EE DISTRIBUTION" in v_up:
        return f"https://www.eedistribution.com/search?q={q}"
    if "FRONTIER" in v_up:
        return f"https://www.frontiercoop.com/catalogsearch/result/?q={q}"
    if "ATLANTIC SPICE" in v_up:
        return f"https://www.atlanticspice.com/search?q={q}"
    if "MSC" in v_up:
        return f"https://www.mscdirect.com/browse/tn?searchterm={q}"
    if "MOTION" in v_up:
        return f"https://www.motion.com/products/search?q={q}"
    if "IMPERIAL" in v_up:
        return f"https://www.imperialdade.com/search?q={q}"
    if "GLOBAL INDUSTRIAL" in v_up:
        return f"https://www.globalindustrial.com/searchResult?q={q}"
    if "CLEARBRAND" in v_up:
        return f"https://www.clearbrand.com/search?q={q}"
    if "LOLLICUP" in v_up:
        return f"https://lollicupstore.com/search?q={q}"
    if "BCI" in v_up:
        return f"https://www.bcidist.com/search?q={q}"
    if "AFFIRMA" in v_up:
        return f"https://affirmadistribution.com/search?q={q}"
    if "CONTARMARKET" in v_up:
        return f"https://contarmarket.com/search?q={q}"
    if "WAWAK" in v_up:
        return f"https://www.wawak.com/search?q={q}"
    if "WEINERS" in v_up:
        return f"https://weinersltd.com/search?q={q}"
    return ""


def norm_brand(text: str) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> set[str]:
    blocked = set()
    for p in BLOCKLIST_PATHS:
        if p.exists():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(data, list):
                    blocked.update(norm_brand(x) for x in data if isinstance(x, str) and x)
                elif isinstance(data, dict):
                    blocked.update(norm_brand(b) for b in data.get("permanent_blocks", []) if isinstance(b, str) and b)
                    for entry in data.get("brands", []):
                        if isinstance(entry, str) and entry:
                            blocked.add(norm_brand(entry))
                        elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                            blocked.add(norm_brand(entry.get("brand", "")))
            except Exception as e:
                print(f"[WARN] Could not parse {p}: {e}")
    return {b for b in blocked if b}


def is_brand_blocked(brand: str, blocked_brands: set[str]) -> bool:
    """Exact brand or word-boundary regex match on normalized brand only."""
    b_up = norm_brand(brand)
    if not b_up or b_up in ("UNKNOWN", "GENERIC", "N/A") or b_up in blocked_brands:
        return True
    return any(
        len(rb) >= 4 and (b_up == rb or re.search(rf"\b{re.escape(rb)}\b", b_up))
        for rb in blocked_brands
    )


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
    if any(tok in combined for tok in ("UNGATED", "ELIGIBLE", "APPROVED", "READY_TO_BUY", "YES")):
        if "NOT_ELIGIBLE" not in combined and "NEEDS" not in combined and "INELIGIBLE" not in combined:
            return "YES"
    return "NO"


def collect_code_gs_payload_leads() -> list[dict]:
    if not DB_PATH.exists():
        raise FileNotFoundError(f"Database not found at {DB_PATH}")

    blocked_brands = load_blocked_brands()
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    tables = {r["name"] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if "verified_deals" not in tables:
        conn.close()
        return []

    # Normalize vendor names and resurrect valid secondary-distributor leads pruned by the old $500 gate
    for raw_v, canonical_v in VENDOR_ALIASES.items():
        cur.execute(
            "UPDATE verified_deals SET vendor = ? WHERE UPPER(TRIM(COALESCE(vendor, ''))) = ? AND vendor != ?",
            (canonical_v, raw_v, canonical_v),
        )
    cur.execute("""
        UPDATE verified_deals
        SET status = 'ACTIVE'
        WHERE status = 'LOW_VELOCITY_PRUNED'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
          AND COALESCE(wholesale_cost, 0) > 0
          AND COALESCE(monthly_velocity, 0) >= ?
          AND COALESCE(net_profit, 0) >= ?
          AND (COALESCE(net_profit, 0) * (COALESCE(monthly_velocity, 0) / 3.0)) >= ?
    """, (int(MIN_VERIFIED_VELOCITY), float(MIN_VERIFIED_NET_PROFIT), float(MIN_VERIFIED_PROFIT_POOL)))
    conn.commit()

    cc_by_asin: dict[str, dict] = {}
    if "candidate_cache" in tables:
        for row in cur.execute("SELECT * FROM candidate_cache").fetchall():
            d = dict(row)
            asin = str(d.get("asin") or "").strip().upper()
            if len(asin) == 10:
                cc_by_asin[asin] = {k: v for k, v in d.items() if v is not None and v != ""}

    formatted_leads: list[dict] = []
    for row in cur.execute("SELECT * FROM verified_deals").fetchall():
        vd = dict(row)
        asin = str(vd.get("asin") or "").strip().upper()
        if len(asin) != 10:
            continue

        r = {**cc_by_asin.get(asin, {}), **{k: v for k, v in vd.items() if v is not None and v != ""}}
        raw_status = str(first_val(r, ("status", "pipeline_status", "lead_status", "state"), "")).upper().strip()
        if raw_status not in ALLOWED_ACTIVE_STATUSES:
            continue

        notes_str = str(first_val(r, ("notes",), ""))
        is_finalized_po = ("FINALIZED" in raw_status) or ("FINALIZED" in notes_str.upper())

        brand = str(first_val(r, ("brand", "manufacturer", "brand_name", "Brand"), "")).strip()
        if not brand or len(brand) < 2 or is_brand_blocked(brand, blocked_brands):
            continue

        raw_vendor = str(first_val(r, ("vendor", "matched_vendor", "supplier_name", "distributor"), "")).strip()
        vendor = normalize_vendor_name(raw_vendor)
        if not vendor or "UNMAPPED" in vendor.upper() or "NEEDS CATALOG" in vendor.upper() or vendor.upper().startswith("TARGET BRAND:"):
            continue

        wt = to_float(first_val(r, ("weight_lbs", "item_weight", "package_weight_lbs", "weight"), 1.0))
        if not is_finalized_po and wt > MAX_PARCEL_WEIGHT_LBS:
            continue

        bb = to_float(first_val(r, ("buy_box_price", "effective_bb", "current_bb", "bb_price", "buy_box"), 0.0))
        fbm_price = to_float(first_val(r, ("lowest_fbm_price", "fbm_price"), 0.0))
        avg90_bb = to_float(first_val(r, ("avg90_bb", "avg_90_bb"), 0.0))
        active_price = min([p for p in (bb, fbm_price) if p > 0], default=0.0)
        if not is_finalized_po and active_price < MIN_BUY_BOX:
            continue

        ws_cost = round(to_float(first_val(r, ("wholesale_cost", "landed_bundle_cogs", "unit_cost"), 0.0)), 2)
        if ws_cost <= 0.25 or ws_cost >= active_price:
            continue

        vel = to_int(first_val(r, ("monthly_velocity", "monthly_sold", "est_monthly_sales", "velocity"), 0))
        drops_90 = to_int(first_val(r, ("drops_90", "sales_rank_drops_90"), 0))
        if vel <= 0 and drops_90 > 0:
            vel = max(1, round((drops_90 / 3.0) * 1.15))
        if not is_finalized_po and vel < int(MIN_VERIFIED_VELOCITY):
            continue

        comp_fba = max(0, to_int(first_val(r, ("competitive_fba", "fba_sellers", "num_fba_sellers"), 0), 0))
        total_sellers = max(2, to_int(first_val(r, ("total_sellers", "num_sellers", "offer_count"), 3), 3))
        fbm_sellers = max(0, to_int(first_val(r, ("fbm_sellers",), max(0, total_sellers - comp_fba)), 0))

        net_profit = round(to_float(first_val(r, ("net_profit", "profit"), 0.0)), 2)
        if net_profit <= 0:
            ref_fee = round(active_price * 0.15, 2)
            fba_fee = to_float(first_val(r, ("fba_fee",), round(min(6.75, max(3.68, active_price * 0.15)), 2)))
            net_profit = round(active_price - ref_fee - fba_fee - ws_cost, 2)
        if not is_finalized_po and net_profit < float(MIN_VERIFIED_NET_PROFIT):
            continue

        our_share = max(1, round(vel / float(max(2, total_sellers))))
        your_pool = round(our_share * net_profit, 2)
        if not is_finalized_po and your_pool < float(MIN_VERIFIED_PROFIT_POOL):
            continue

        bsr = to_int(first_val(r, ("sales_rank", "bsr", "rank"), 0))
        title = str(first_val(r, ("title", "product_title", "item_name"), ""))[:160]
        if not title:
            continue

        pack_count = max(1, to_int(first_val(r, ("pack_count", "target_amazon_pack", "pack_qty"), 1)))
        category = str(first_val(r, ("category", "product_group", "department"), "Industrial & Scientific")).strip()
        is_ungated = parse_is_ungated(str(first_val(r, ("is_ungated", "gating_status"), "")), raw_status)
        is_hazmat = str(first_val(r, ("is_hazmat", "hazmat"), "NO")).upper()
        if is_hazmat not in ("YES", "NO"):
            is_hazmat = "NO"

        mpn = str(first_val(r, ("mpn",), ""))
        upc = str(first_val(r, ("upc",), ""))
        direct_url = build_direct_vendor_url(vendor, mpn, upc, title, str(first_val(r, ("direct_url",), "")))
        tier_rank = 2 if is_finalized_po else (0 if raw_status in ("MANUAL_REVIEW", "LOW_CONFIDENCE") else 1)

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
            "vendor_unit_cost": round(ws_cost / pack_count, 2),
            "net_profit": net_profit,
            "monthly_velocity": vel,
            "monthly_profit_pool": round(vel * net_profit, 2),
            "drops_90": drops_90,
            "sales_rank": bsr,
            "is_ungated": is_ungated,
            "is_hazmat": is_hazmat,
            "mpn": mpn,
            "upc": upc,
            "direct_url": direct_url,
            "status": "PO #1 FINALIZED" if is_finalized_po else "Ready for Order",
            "notes": notes_str,
            "_tier": tier_rank,
            "_pool": your_pool,
        })

    conn.close()
    formatted_leads.sort(key=lambda x: (x["_tier"], x["_pool"]), reverse=True)
    if len(formatted_leads) > MAX_TOTAL_SYNC_ROWS:
        formatted_leads = formatted_leads[:MAX_TOTAL_SYNC_ROWS]

    for item in formatted_leads:
        item.pop("_tier", None)
        item.pop("_pool", None)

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
                if "lock timeout" in body.lower() and attempt < MAX_RETRIES:
                    wait = 10.0 * attempt
                    print(f"  [RETRY {attempt}/{MAX_RETRIES}] {label} hit Apps Script Lock timeout — sleeping {wait:.0f}s...")
                    time.sleep(wait)
                    continue
                try:
                    return json.loads(body)
                except Exception:
                    return {"raw": body}
        except (TimeoutError, socket.timeout, urllib.error.URLError, urllib.error.HTTPError) as e:
            print(f"  [RETRY {attempt}/{MAX_RETRIES}] {label} failed: {e}")
            if attempt == MAX_RETRIES:
                raise
            time.sleep(4.0 * attempt)
    return {}


def run_sync() -> None:
    webhook_url = resolve_webhook_url()
    leads = collect_code_gs_payload_leads()
    if not leads:
        print(f"[SYNC] 0 verified leads (>={MIN_VERIFIED_VELOCITY} u/mo, >=${MIN_VERIFIED_PROFIT_POOL:.0f}/mo pool) to sync.")
        return

    total_batches = max(1, math.ceil(len(leads) / BATCH_SIZE))
    print(f"[SYNC] Sending {len(leads)} verified leads across {total_batches} batches...")

    lock_fp = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX)
        for b_idx in range(total_batches):
            chunk = leads[b_idx * BATCH_SIZE : (b_idx + 1) * BATCH_SIZE]
            is_first = (b_idx == 0)
            is_last = (b_idx == total_batches - 1)
            payload = {
                "action": "BATCH_UPDATE_LEADS" if is_first else "APPEND_LEADS",
                "preserve_formulas": True,
                "preserve_tab_order": True,
                "sort_ungated_roi": is_last,
                "leads": chunk,
                "skip_sync": not is_last,
            }
            post_batch(
                webhook_url,
                payload,
                f"Batch {b_idx + 1}/{total_batches} ({payload['action']}, {len(chunk)} sent, skip_sync={not is_last})",
            )
            time.sleep(1.5)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass

    print("[DONE] Sync complete. All distributor tabs and summary tabs updated.")


if __name__ == "__main__":
    run_sync()
