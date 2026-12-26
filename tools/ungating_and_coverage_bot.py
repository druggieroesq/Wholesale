#!/usr/bin/env python3
"""
tools/ungating_and_coverage_bot.py (v1.3 — Word-Boundary Blocklist + Excluded Vendor Shield + Terminal Status Guard)
----------------------------------------------------------------------------------------------------------------------
South Florida Zero-Loss Ungating & Distributor Coverage Analyzer (v1.3):
- Upgrades in v1.3:
  - Uses `load_dotenv(ROOT_DIR / ".env", override=False)` so cron/CLI shell overrides are preserved.
  - Upgrades `is_brand_blocked()` to exact match or word-boundary regex (`\b...\b`) on normalized brand only.
  - Excludes `ZORO` and `MIDLAND` (including `MIDLAND METAL` removed from `SOUTH_FL_LOCAL_VENDORS`)
    so parked/excluded vendors never appear as unlock anchors.
  - Excludes all terminal/audit statuses (`REJECTED_BAD_COGS`, `REJECTED_PACK_AMBIGUOUS`, `BCI_RESTRICTED`,
    `BCI_OOS_DISCONTINUED`, `ZORO_PAUSED`, `PAUSED_VENDOR`, `LOW_VELOCITY_PRUNED`, `QUARANTINED_MISSING_UPC`).
- Preserves v1.2 zero-loss break-even unlock anchors, South FL will-call prioritization, WAL + 60s busy_timeout,
  ISO-8601 UTC timestamps, and JSON + Markdown battle plans in `/app/data/reports/`.
"""

import argparse
import json
import logging
import os
import re
import sqlite3
import sys
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Set, Tuple

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] UngatingBot: %(message)s",
)
logger = logging.getLogger("UngatingBot")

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

OUT_JSON = REPORTS_DIR / "ungating_battle_plan.json"
OUT_MD = REPORTS_DIR / "ungating_battle_plan.md"

EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND", "CONTOUR")

SOUTH_FL_LOCAL_VENDORS = {
    "CONTARMARKET",
    "PRIME NATIONAL",
    "BCI",
    "AFFIRMA",
    "MARLO BEAUTY",
    "MARLO BEAUTY SUPPLY",
    "FASTENAL",
}

EXCLUDED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "DISMISSED",
    "QUARANTINED_PACK_CHECK",
    "QUARANTINED_MISSING_UPC",
    "BCI_RESTRICTED",
    "BCI_OOS_DISCONTINUED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
)
EXCLUDED_STATUS_SQL = ", ".join(f"'{s}'" for s in EXCLUDED_STATUSES)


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
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if b}
                blocked |= {norm_brand(b) for b in raw.get("blocked_brands", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_brand(entry.get("brand", "")))
        except Exception:
            pass
    return {b for b in blocked if b}


def is_brand_blocked(brand: Any, blocked: Set[str]) -> bool:
    """v1.3: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def run_ungating_analysis(
    min_net_per_unit: float = 0.00,
    max_invoice_budget: float = 650.0,
    min_our_share_velocity: float = 15.0,
) -> dict:
    if not os.path.exists(DB_PATH):
        raise FileNotFoundError(f"Database not found at {DB_PATH}")

    blocked_brands = load_blocked_brands()

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    rejected_asins = set()
    try:
        cur.execute("SELECT asin FROM rejected_asins")
        rejected_asins = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}
    except Exception:
        pass

    quarantined_asins = set()
    try:
        cur.execute("SELECT asin FROM reverify_queue WHERE COALESCE(resolved, 0) = 0")
        quarantined_asins = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}
    except Exception:
        pass

    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}

    join_sql = "LEFT JOIN candidate_cache c ON UPPER(TRIM(v.asin)) = UPPER(TRIM(c.asin))" if cc_cols else ""
    sellers_col = "COALESCE(c.num_sellers, 3)" if "num_sellers" in cc_cols else "3"
    gating_col = "COALESCE(c.gating_status, '')" if "gating_status" in cc_cols else "''"
    upc_col = "COALESCE(c.upc, '')" if "upc" in cc_cols else "''"
    mpn_col = "COALESCE(c.mpn, '')" if "mpn" in cc_cols else "''"

    cur.execute(f"""
        SELECT
            v.asin,
            COALESCE(v.title, '') AS title,
            COALESCE(v.brand, '') AS brand,
            UPPER(TRIM(COALESCE(v.vendor, ''))) AS vendor,
            COALESCE(v.wholesale_cost, 0) AS wholesale_cost,
            COALESCE(v.buy_box_price, 0) AS buy_box_price,
            COALESCE(v.net_profit, 0) AS net_profit,
            COALESCE(v.roi_pct, v.roi_percent, 0) AS roi_pct,
            COALESCE(v.monthly_velocity, 5) AS monthly_velocity,
            COALESCE(v.monthly_profit_pool, 0) AS monthly_profit_pool,
            COALESCE(v.notes, '') AS notes,
            COALESCE(v.direct_url, '') AS direct_url,
            UPPER(TRIM(COALESCE(v.status, 'ACTIVE'))) AS status,
            {sellers_col} AS num_sellers,
            {gating_col} AS cc_gating,
            {upc_col} AS upc,
            {mpn_col} AS mpn
        FROM verified_deals v
        {join_sql}
        WHERE COALESCE(v.wholesale_cost, 0) > 0.10
          AND COALESCE(v.net_profit, 0) >= ?
          AND UPPER(TRIM(COALESCE(v.status, 'ACTIVE'))) NOT IN ({EXCLUDED_STATUS_SQL})
          AND UPPER(COALESCE(v.vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(v.vendor, '')) NOT LIKE '%MIDLAND%'
    """, (min_net_per_unit,))

    brand_groups = defaultdict(list)
    vendor_coverage = defaultdict(lambda: {"skus": 0, "ungated": 0, "gated": 0, "pool": 0.0, "your_share": 0.0})

    for r in cur.fetchall():
        asin = str(r["asin"] or "").strip().upper()
        if len(asin) != 10 or asin in rejected_asins or asin in quarantined_asins:
            continue

        vendor = str(r["vendor"] or "").strip()
        if (
            not vendor
            or vendor.startswith("TARGET BRAND:")
            or "UNMAPPED" in vendor
            or any(ex in vendor for ex in EXCLUDED_VENDORS)
        ):
            continue

        brand = str(r["brand"] or "").strip()
        if is_brand_blocked(brand, blocked_brands):
            continue

        ws = float(r["wholesale_cost"] or 0.0)
        bb = float(r["buy_box_price"] or 0.0)
        net = float(r["net_profit"] or 0.0)
        roi = float(r["roi_pct"] or 0.0)
        vel = max(1, int(r["monthly_velocity"] or 5))
        pool = float(r["monthly_profit_pool"] or (vel * net))
        sellers = min(4, max(1, int(r["num_sellers"] or 2)))
        our_share_units = round(vel / sellers, 1)
        your_share = round(our_share_units * net, 2)

        status_up = str(r["status"] or "")
        notes_up = str(r["notes"] or "").upper()
        cc_gate_up = str(r["cc_gating"] or "").upper()

        is_ungated = (
            status_up == "READY_TO_BUY"
            or cc_gate_up in ("UNRESTRICTED", "AUTO_UNGATED", "UNGATED", "APPROVED", "YES")
            or "[UNGATED]" in notes_up
            or "VERIFIED UNGATED" in notes_up
        )

        vc = vendor_coverage[vendor]
        vc["skus"] += 1
        vc["pool"] += pool
        vc["your_share"] += your_share
        if is_ungated:
            vc["ungated"] += 1
        else:
            vc["gated"] += 1

        if not is_ungated:
            brand_groups[norm_brand(brand)].append({
                "asin": asin,
                "brand": brand,
                "title": str(r["title"] or "").strip(),
                "vendor": vendor,
                "upc": str(r["upc"] or "").strip(),
                "mpn": str(r["mpn"] or "").strip(),
                "wholesale_cost": round(ws, 2),
                "buy_box_price": round(bb, 2),
                "net_profit": round(net, 2),
                "roi_pct": round(roi, 1),
                "monthly_velocity": vel,
                "our_share_units": our_share_units,
                "monthly_profit_pool": round(pool, 2),
                "your_share_pool": your_share,
                "ten_unit_invoice_cost": round(ws * 10.0, 2),
                "ten_unit_net_profit": round(net * 10.0, 2),
                "direct_url": str(r["direct_url"] or "").strip(),
                "south_fl_priority": any(v in vendor for v in SOUTH_FL_LOCAL_VENDORS),
                "fast_sellthrough": our_share_units >= min_our_share_velocity,
            })

    conn.close()

    ranked_brands = []
    for _, items in brand_groups.items():
        items_by_cost = sorted(
            items,
            key=lambda x: (
                0 if x["south_fl_priority"] else 1,
                0 if x["fast_sellthrough"] else 1,
                x["ten_unit_invoice_cost"],
                -x["net_profit"],
            ),
        )
        anchor = items_by_cost[0]
        if anchor["ten_unit_invoice_cost"] > max_invoice_budget:
            continue

        total_brand_pool = round(sum(x["monthly_profit_pool"] for x in items), 2)
        total_brand_share = round(sum(x["your_share_pool"] for x in items), 2)
        vendors_for_brand = sorted({x["vendor"] for x in items})
        capital_efficiency = round(total_brand_share / max(1.0, anchor["ten_unit_invoice_cost"]), 2)

        ranked_brands.append({
            "brand": anchor["brand"],
            "gated_sku_count": len(items),
            "vendors": vendors_for_brand,
            "south_fl_local": any(x["south_fl_priority"] for x in items),
            "unlocked_monthly_pool": total_brand_pool,
            "unlocked_your_share": total_brand_share,
            "anchor_asin": anchor["asin"],
            "anchor_vendor": anchor["vendor"],
            "anchor_title": anchor["title"][:110],
            "anchor_upc_mpn": anchor["upc"] or anchor["mpn"] or anchor["asin"],
            "anchor_our_share_units": anchor["our_share_units"],
            "ten_unit_invoice_cost": anchor["ten_unit_invoice_cost"],
            "ten_unit_net_profit": anchor["ten_unit_net_profit"],
            "anchor_roi_pct": anchor["roi_pct"],
            "capital_efficiency_ratio": capital_efficiency,
            "anchor_url": anchor["direct_url"],
        })

    ranked_brands.sort(
        key=lambda b: (1 if b["south_fl_local"] else 0, b["unlocked_your_share"], b["capital_efficiency_ratio"]),
        reverse=True,
    )

    coverage_summary = {
        k: {
            "skus": v["skus"],
            "ungated": v["ungated"],
            "gated": v["gated"],
            "total_pool": round(v["pool"], 2),
            "your_share": round(v["your_share"], 2),
        }
        for k, v in sorted(vendor_coverage.items(), key=lambda kv: kv[1]["pool"], reverse=True)
    }

    report = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "distributor_coverage": coverage_summary,
        "total_zero_loss_brands": len(ranked_brands),
        "top_ungating_targets": ranked_brands[:40],
    }

    OUT_JSON.write_text(json.dumps(report, indent=2), encoding="utf-8")

    md_lines = [
        "# South Florida Zero-Loss Ungating & Distributor Coverage Plan (v1.3)",
        f"Generated: {report['generated_utc']}",
        "",
        "## 1. Active Distributor Coverage",
        "| Distributor | Total SKUs | Ungated | Gated | Total Listing Pool | Est. Your Share |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for vend, stats in coverage_summary.items():
        md_lines.append(
            f"| {vend} | {stats['skus']} | {stats['ungated']} | {stats['gated']} | "
            f"${stats['total_pool']:,.2f}/mo | ${stats['your_share']:,.2f}/mo |"
        )

    md_lines.extend([
        "",
        "## 2. Top Zero-Loss 10-Unit Brand Unlocks",
        "| Rank | Brand | Vendor | Gated SKUs | 10-Unit Invoice | 10-Unit Net Profit | Share Vel | Unlocked Your Share | Anchor ASIN |",
        "|---:|---|---|---:|---:|---:|---:|---:|---|",
    ])
    for idx, b in enumerate(ranked_brands[:25], 1):
        md_lines.append(
            f"| {idx} | {b['brand']} | {b['anchor_vendor']} | {b['gated_sku_count']} | "
            f"${b['ten_unit_invoice_cost']:,.2f} | +${b['ten_unit_net_profit']:,.2f} | "
            f"{b['anchor_our_share_units']}/mo | ${b['unlocked_your_share']:,.2f}/mo | `{b['anchor_asin']}` |"
        )

    OUT_MD.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    logger.info(
        f"Zero-loss ungating plan generated: {len(ranked_brands)} brands ranked across "
        f"{len(coverage_summary)} active distributors -> {OUT_JSON}"
    )
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="South Florida Zero-Loss Ungating & Coverage Analyzer (v1.3)")
    parser.add_argument("--min-net", type=float, default=0.00, help="Minimum net profit per unit ($, default 0.00 break-even)")
    parser.add_argument("--max-invoice", type=float, default=650.0, help="Max 10-unit invoice cost ($)")
    parser.add_argument("--min-share-vel", type=float, default=15.0, help="Preferred min monthly share velocity (units/mo)")
    args = parser.parse_args()
    res = run_ungating_analysis(
        min_net_per_unit=args.min_net,
        max_invoice_budget=args.max_invoice,
        min_our_share_velocity=args.min_share_vel,
    )
    print(f"Distributors Indexed: {len(res['distributor_coverage'])} | Zero-Loss Brands Ranked: {res['total_zero_loss_brands']}")
    for idx, b in enumerate(res["top_ungating_targets"][:15], 1):
        print(
            f"  #{idx:<2} {b['brand']:<24} | {b['anchor_vendor']:<15} | {b['gated_sku_count']:>3} SKUs | "
            f"10u Inv: ${b['ten_unit_invoice_cost']:>6.2f} (+${b['ten_unit_net_profit']:>5.2f} net) | "
            f"Share: {b['anchor_our_share_units']:>4.1f}/mo | Unlocks: ${b['unlocked_your_share']:>9,.2f}/mo | ASIN {b['anchor_asin']}"
        )
