#!/usr/bin/env python3
"""
Step 1: AI Budget-Constrained Wholesale Portfolio & Ungating Optimizer for BCI.
- Auto-drops SP-API NOT_ELIGIBLE ASINs.
- Flags APPROVAL_REQUIRED items, enforces 10-unit ungating floor, and embeds direct approval links.
- Spreads capital across distinct brands & SKUs using a single-SKU risk cap.
"""
import argparse
import csv
import math
import sqlite3
from pathlib import Path

DATA_DIR = Path("/app/data")
HITS_CSV = DATA_DIR / "reports" / "cross_catalog_verified_hits.csv"
BCI_INDEX = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed" / "bci_normalized_index.csv"
DB_PATH = DATA_DIR / "hunter_engine.db"
OUT_CSV = DATA_DIR / "reports" / "bci_purchase_order.csv"


def load_asin_restrictions() -> dict[str, dict]:
    """Return map of ASIN -> {'status': 'ALLOWED'|'APPROVAL_REQUIRED'|'NOT_ELIGIBLE', 'url': str}."""
    statuses: dict[str, dict] = {}
    if not DB_PATH.exists():
        return statuses
    try:
        conn = sqlite3.connect(str(DB_PATH))
        cur = conn.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        for t in tables:
            cols = [r[1].lower() for r in cur.execute(f"PRAGMA table_info({t})")]
            if "asin" in cols and ("status" in cols or "restriction_status" in cols or "restricted" in cols):
                for row in cur.execute(f"SELECT * FROM {t}").fetchall():
                    rec = dict(zip(cols, row))
                    asin = str(rec.get("asin") or "").upper().strip()
                    raw = str(rec.get("restriction_status") or rec.get("status") or rec.get("restricted") or "").upper()
                    link = str(rec.get("approval_url") or rec.get("link") or rec.get("url") or "").strip()
                    if not asin:
                        continue
                    if "NOT_ELIGIBLE" in raw or "BLOCKED" in raw:
                        statuses[asin] = {"status": "NOT_ELIGIBLE", "url": ""}
                    elif "APPROVAL" in raw or raw in {"1", "TRUE", "GATED", "RESTRICTED"}:
                        statuses[asin] = {
                            "status": "APPROVAL_REQUIRED",
                            "url": link or f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
                        }
                    elif "ALLOWED" in raw or raw in {"0", "FALSE", "OPEN", "UNGATED"}:
                        statuses[asin] = {"status": "ALLOWED", "url": ""}
        conn.close()
    except Exception:
        pass
    return statuses


def load_bci_catalog_meta() -> dict[str, dict]:
    """Map BCI SKU / UPC -> vendor item number, case pack, and category."""
    meta: dict[str, dict] = {}
    if not BCI_INDEX.exists():
        return meta
    with open(BCI_INDEX, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            pack = max(1, int(float(r.get("pack_qty") or r.get("case_pack") or 1)))
            entry = {
                "bci_item_no": (r.get("sku") or r.get("item_no") or r.get("vendor_sku") or "").strip(),
                "upc": (r.get("upc") or r.get("barcode") or "").strip(),
                "pack_qty": pack,
                "category": (r.get("category") or "").strip(),
            }
            for k in (entry["bci_item_no"], entry["upc"]):
                if k:
                    meta[k] = entry
    return meta


def optimize_order(budget: float, max_sku_share: float, target_days: int) -> None:
    if not HITS_CSV.exists():
        print(f"ERROR: Missing {HITS_CSV}")
        return

    restrictions = load_asin_restrictions()
    bci_meta = load_bci_catalog_meta()
    max_spend_per_sku = budget * max_sku_share

    candidates = []
    skipped_not_eligible = 0

    with open(HITS_CSV, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            vendor = (r.get("matched_vendor") or "").lower()
            if "bci" not in vendor:
                continue

            asin = (r.get("asin") or "").upper().strip()
            brand = (r.get("brand") or "").strip()
            title = (r.get("title") or "").strip()
            cost = float(r.get("wholesale_cost") or 0)
            profit = float(r.get("net_profit") or 0)
            buy_box = float(r.get("buy_box") or 0)
            monthly_sales = max(10.0, float(r.get("monthly_velocity") or 30))
            fba_sellers = max(1.0, float(r.get("competitive_fba") or 3))

            if cost <= 0 or profit <= 1.50:
                continue

            roi = profit / cost
            if roi < 0.22:
                continue

            rest_info = restrictions.get(
                asin,
                {
                    "status": "UNCHECKED",
                    "url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
                },
            )
            if rest_info["status"] == "NOT_ELIGIBLE":
                skipped_not_eligible += 1
                continue

            is_gated = rest_info["status"] in {"APPROVAL_REQUIRED", "UNCHECKED"}
            matched_key = (r.get("matched_key") or r.get("upc") or "").strip()
            meta = bci_meta.get(matched_key, {})
            pack_qty = meta.get("pack_qty", 1)
            bci_item = meta.get("bci_item_no") or matched_key
            upc = meta.get("upc") or matched_key

            my_monthly_share = monthly_sales / (fba_sellers + 1.0)
            desired_units = max(4, math.ceil(my_monthly_share * (target_days / 30.0)))

            if is_gated and desired_units < 10:
                desired_units = 10

            order_qty = math.ceil(desired_units / pack_qty) * pack_qty

            max_units_by_risk = int(max_spend_per_sku // cost)
            if max_units_by_risk < pack_qty:
                continue
            if order_qty > max_units_by_risk:
                order_qty = (max_units_by_risk // pack_qty) * pack_qty

            if is_gated and order_qty < 10:
                continue

            line_cost = round(order_qty * cost, 2)
            expected_profit = round(order_qty * profit, 2)
            est_days_to_sell = round((order_qty / max(0.25, my_monthly_share)) * 30.0, 1)

            velocity_roi = roi * (30.0 / max(15.0, est_days_to_sell))
            ungate_multiplier = 1.35 if is_gated else 1.0
            score = velocity_roi * ungate_multiplier

            check_url = "READY_TO_LIST" if rest_info["status"] == "ALLOWED" else rest_info["url"]

            candidates.append({
                "BCI_Item_No": bci_item,
                "UPC": upc,
                "ASIN": asin,
                "Brand": brand,
                "Product_Title": title,
                "Gate_Status": rest_info["status"],
                "Seller_Central_Check_URL": check_url,
                "Case_Pack": pack_qty,
                "Order_Qty": order_qty,
                "Unit_Cost": round(cost, 2),
                "Line_Total_Cost": line_cost,
                "Buy_Box": round(buy_box, 2),
                "Net_Profit_Unit": round(profit, 2),
                "Expected_Total_Profit": expected_profit,
                "ROI_Pct": round(roi * 100, 1),
                "Est_Days_To_Sell": est_days_to_sell,
                "Portfolio_Score": round(score, 4),
            })

    candidates.sort(key=lambda x: x["Portfolio_Score"], reverse=True)
    selected = []
    seen_brands: dict[str, int] = {}
    spent = 0.0

    for item in candidates:
        b_key = item["Brand"].upper()
        if seen_brands.get(b_key, 0) >= 2:
            continue
        if spent + item["Line_Total_Cost"] <= budget:
            selected.append(item)
            seen_brands[b_key] = seen_brands.get(b_key, 0) + 1
            spent += item["Line_Total_Cost"]

    with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
        if selected:
            w = csv.DictWriter(f, fieldnames=list(selected[0].keys()))
            w.writeheader()
            w.writerows(selected)

    total_profit = sum(x["Expected_Total_Profit"] for x in selected)
    ungate_count = sum(1 for x in selected if x["Gate_Status"] != "ALLOWED")
    print(f"\n=== BCI OPTIMIZED PURCHASE ORDER (${budget:,.2f} Budget) ===")
    print(f"SKUs Selected: {len(selected)} across {len(seen_brands)} distinct brands (Skipped {skipped_not_eligible} NOT_ELIGIBLE)")
    print(f"Total PO Spend: ${spent:,.2f} (${budget - spent:,.2f} buffer remaining)")
    print(f"Expected Net Profit: ${total_profit:,.2f} ({(total_profit / max(1, spent)) * 100:.1f}% blended ROI)")
    print(f"Items Requiring Seller Central Click-Check: {ungate_count}")
    print(f"Saved -> {OUT_CSV}\n")
    for idx, s in enumerate(selected, 1):
        print(f"{idx:2d}. {s['ASIN']} | {s['Brand'][:18]:<18} | Qty: {s['Order_Qty']:3d} | Cost: ${s['Line_Total_Cost']:6.2f} | Profit: ${s['Expected_Total_Profit']:6.2f} ({s['ROI_Pct']}%) | {s['Gate_Status']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--budget", type=float, default=1500.0, help="Total dollar budget for this BCI PO")
    p.add_argument("--max-sku-share", type=float, default=0.15, help="Max fraction of budget per SKU (default 15%)")
    p.add_argument("--days", type=int, default=45, help="Target days of supply per SKU (default 45)")
    args = p.parse_args()
    optimize_order(args.budget, args.max_sku_share, args.days)
