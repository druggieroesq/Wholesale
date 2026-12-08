#!/usr/bin/env python3
"""
True-Economics AI Wholesale Portfolio & Multi-Brand/Category Ungating Optimizer for BCI.
- Unions cross_catalog_verified_hits.csv AND direct normalized UPC/EAN matching from bci_normalized_index.csv.
- Verifies live BCI stock (qty_on_hand >= order_qty) using exact columns (bci_item, unit_cost, case_qty, qty_on_hand).
- Phase 1 Quota: Guarantees 10+ distinct Brands & maximum Categories unlocked with 10-unit door-opener seeds.
- Phase 2 Fill: Deploys remaining ~$5,000 budget into high-ROI 30-day restocks without exceeding 30-day stock max.
"""
import argparse
import csv
import math
import re
import sqlite3
from pathlib import Path

DATA_DIR = Path("/app/data")
HITS_CSV = DATA_DIR / "reports" / "cross_catalog_verified_hits.csv"
BCI_INDEX = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed" / "bci_normalized_index.csv"
DB_PATH = DATA_DIR / "hunter_engine.db"
OUT_CSV = DATA_DIR / "reports" / "bci_purchase_order.csv"

HIGH_THRESHOLD_PET_CONSUMABLE_RE = re.compile(
    r"\b(food|treat|treats|kibble|chew|chews|supplement|vitamin|ear\s*wipe|grooming\s*wipe|shampoo|conditioner|water\s*additive|dental|probiotic|churu|puree|air\s*dried|rawternative)\b",
    re.IGNORECASE,
)


def norm_code(raw: str) -> str:
    digits = "".join(c for c in str(raw or "") if c.isdigit()).lstrip("0")
    return digits if len(digits) >= 8 else ""


def load_candidate_cache() -> tuple[dict[str, dict], dict[str, dict]]:
    by_asin: dict[str, dict] = {}
    by_upc: dict[str, dict] = {}
    if not DB_PATH.exists():
        return by_asin, by_upc
    conn = sqlite3.connect(str(DB_PATH))
    cur = conn.cursor()
    cols = [r[1] for r in cur.execute("PRAGMA table_info(candidate_cache)")]
    for row in cur.execute("SELECT * FROM candidate_cache"):
        rec = dict(zip(cols, row))
        asin = str(rec.get("asin") or "").upper().strip()
        if asin:
            by_asin[asin] = rec
            for code_col in ("upc", "ean"):
                nc = norm_code(rec.get(code_col) or "")
                if nc and nc not in by_upc:
                    by_upc[nc] = rec
    conn.close()
    return by_asin, by_upc


def load_bci_index() -> tuple[dict[str, dict], dict[str, dict]]:
    by_upc: dict[str, dict] = {}
    by_item: dict[str, dict] = {}
    if not BCI_INDEX.exists():
        return by_upc, by_item
    with open(BCI_INDEX, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            entry = {
                "bci_item": (r.get("bci_item") or "").strip(),
                "upc": (r.get("upc") or "").strip(),
                "mpn": (r.get("mpn") or "").strip(),
                "brand": (r.get("brand") or "").strip(),
                "title": (r.get("title") or "").strip(),
                "unit_cost": float(r.get("unit_cost") or 0),
                "case_qty": max(1, int(float(r.get("case_qty") or 1))),
                "qty_on_hand": int(float(r.get("qty_on_hand") or 0)),
            }
            nc = norm_code(entry["upc"])
            if nc:
                by_upc[nc] = entry
            if entry["bci_item"]:
                by_item[entry["bci_item"]] = entry
    return by_upc, by_item


def infer_amazon_pack_qty(db_rec: dict, title: str) -> int:
    db_pack = int(float(db_rec.get("amazon_pack_qty") or 1))
    if db_pack > 1:
        return db_pack
    m = re.search(
        r"(?:\bpack\s*of\s*|\bset\s*of\s*|\(|\[|\b)(\d{1,2})\s*(?:-?\s*pack|\s*-?\s*count|\s*ct\b)",
        title,
        re.I,
    )
    if m:
        val = int(m.group(1))
        if 2 <= val <= 36:
            return val
    return 1


def optimize_order(
    budget: float,
    max_sku_share: float,
    target_days: int,
    target_unlocks: int,
    max_per_brand: int,
    max_ungate_seed_cost: float,
) -> None:
    cache_by_asin, cache_by_upc = load_candidate_cache()
    bci_by_upc, bci_by_item = load_bci_index()
    max_spend_per_sku = budget * max_sku_share

    raw_matches: dict[str, dict] = {}

    if HITS_CSV.exists():
        with open(HITS_CSV, newline="", encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                if "bci" not in (r.get("matched_vendor") or "").lower():
                    continue
                asin = (r.get("asin") or "").upper().strip()
                if not asin:
                    continue
                nc = norm_code(r.get("matched_key") or r.get("upc") or "")
                bci_row = bci_by_upc.get(nc) or bci_by_item.get((r.get("matched_key") or "").strip()) or {}
                raw_matches[asin] = {
                    "asin": asin,
                    "db_rec": cache_by_asin.get(asin, {}),
                    "bci_row": bci_row,
                    "single_unit_cost": float(bci_row.get("unit_cost") or r.get("wholesale_cost") or 0),
                    "brand": (r.get("brand") or bci_row.get("brand") or "").strip(),
                    "title": (r.get("title") or bci_row.get("title") or "").strip(),
                    "buy_box_fallback": float(r.get("buy_box") or 0),
                    "vel_fallback": float(r.get("monthly_velocity") or 30),
                    "sellers_fallback": float(r.get("competitive_fba") or 3),
                }

    for nc, bci_row in bci_by_upc.items():
        db_rec = cache_by_upc.get(nc)
        if not db_rec:
            continue
        asin = str(db_rec.get("asin") or "").upper().strip()
        if asin and asin not in raw_matches:
            raw_matches[asin] = {
                "asin": asin,
                "db_rec": db_rec,
                "bci_row": bci_row,
                "single_unit_cost": float(bci_row.get("unit_cost") or 0),
                "brand": (db_rec.get("brand") or bci_row.get("brand") or "").strip(),
                "title": (db_rec.get("title") or bci_row.get("title") or "").strip(),
                "buy_box_fallback": 0.0,
                "vel_fallback": 30.0,
                "sellers_fallback": 3.0,
            }

    candidates = []
    skipped = {
        "not_eligible": 0,
        "hazmat": 0,
        "out_of_stock": 0,
        "pack_or_margin": 0,
        "high_unit_consumable": 0,
        "expensive_seed": 0,
    }

    for asin, m in raw_matches.items():
        db_rec = m["db_rec"]
        bci_row = m["bci_row"]

        if int(float(db_rec.get("is_hazmat") or 0)) == 1:
            skipped["hazmat"] += 1
            continue

        raw_gate = str(db_rec.get("gating_status") or "UNCHECKED").upper().strip()
        if "NOT_ELIGIBLE" in raw_gate or "BLOCKED" in raw_gate:
            skipped["not_eligible"] += 1
            continue
        elif "ALLOWED" in raw_gate or "OPEN" in raw_gate or "UNGATED" in raw_gate:
            gate_status = "ALLOWED"
        elif "APPROVAL" in raw_gate or "GATED" in raw_gate or "RESTRICTED" in raw_gate:
            gate_status = "APPROVAL_REQUIRED"
        else:
            gate_status = "UNCHECKED"

        brand = (db_rec.get("brand") or m["brand"]).strip()
        title = (db_rec.get("title") or m["title"]).strip()
        single_unit_cost = m["single_unit_cost"]
        buy_box = float(db_rec.get("current_bb") or db_rec.get("avg90_bb") or m["buy_box_fallback"] or 0)
        if single_unit_cost <= 0 or buy_box <= 0 or not brand:
            continue

        amz_pack_qty = infer_amazon_pack_qty(db_rec, title)
        prep_fee = 1.25 if amz_pack_qty > 1 else 0.0
        true_amz_unit_cost = round((single_unit_cost * amz_pack_qty) + prep_fee, 2)

        ref_pct = float(db_rec.get("referral_pct") or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        fba_fee = float(db_rec.get("fba_fee") or 5.50)
        true_net_profit = round(buy_box - (buy_box * ref_pct) - fba_fee - true_amz_unit_cost, 2)
        true_roi = true_net_profit / true_amz_unit_cost

        if true_net_profit < 2.00 or true_roi < 0.22 or true_roi > 4.50:
            skipped["pack_or_margin"] += 1
            continue

        is_gated = gate_status != "ALLOWED"
        if is_gated and HIGH_THRESHOLD_PET_CONSUMABLE_RE.search(title):
            skipped["high_unit_consumable"] += 1
            continue

        monthly_sales = max(10.0, float(db_rec.get("monthly_sold") or m["vel_fallback"] or 30))
        num_sellers = max(2.0, float(db_rec.get("num_sellers") or m["sellers_fallback"] or 3))
        my_monthly_share = monthly_sales / num_sellers

        bci_case_pack = int(bci_row.get("case_qty") or 1)
        bci_qoh = int(bci_row.get("qty_on_hand") or 999)
        bci_item = bci_row.get("bci_item") or ""
        upc = bci_row.get("upc") or str(db_rec.get("upc") or "")
        cat_id = str(db_rec.get("category_id") or "GENERAL").strip()

        # Strict 30-day stock ceiling for velocity restocks
        max_30d_units = max(2, math.floor(my_monthly_share * (target_days / 30.0)))
        desired_amz_units = max_30d_units
        order_role = "30D_RESTOCK"

        # Allow 10-unit door-opener seeds for any non-consumable brand under max_ungate_seed_cost
        if is_gated and desired_amz_units < 10:
            ten_unit_cost = 10 * true_amz_unit_cost
            if ten_unit_cost <= max_ungate_seed_cost and my_monthly_share >= 1.0:
                desired_amz_units = 10
                order_role = "10U_UNGATE_SEED"
            else:
                skipped["expensive_seed"] += 1
                continue

        raw_bci_units = desired_amz_units * amz_pack_qty
        bci_order_qty = math.ceil(raw_bci_units / bci_case_pack) * bci_case_pack

        # Cap to available BCI QOH if QOH still meets 10-unit gate (or open restock)
        if bci_qoh < bci_order_qty:
            max_qoh_cases = (bci_qoh // bci_case_pack) * bci_case_pack
            if max_qoh_cases // amz_pack_qty >= (10 if is_gated else 2):
                bci_order_qty = max_qoh_cases
            else:
                skipped["out_of_stock"] += 1
                continue

        final_amz_units = bci_order_qty // amz_pack_qty
        line_cost = round(final_amz_units * true_amz_unit_cost, 2)
        if line_cost > max_spend_per_sku:
            max_amz_units = int(max_spend_per_sku // true_amz_unit_cost)
            if max_amz_units < 2 or (is_gated and max_amz_units < 10):
                continue
            bci_order_qty = math.ceil((max_amz_units * amz_pack_qty) / bci_case_pack) * bci_case_pack
            final_amz_units = bci_order_qty // amz_pack_qty
            line_cost = round(final_amz_units * true_amz_unit_cost, 2)

        expected_profit = round(final_amz_units * true_net_profit, 2)
        est_days_to_sell = round((final_amz_units / max(0.25, my_monthly_share)) * 30.0, 1)

        velocity_roi = true_roi * (30.0 / max(15.0, est_days_to_sell))
        seed_efficiency = (250.0 / max(45.0, line_cost)) if order_role == "10U_UNGATE_SEED" else 1.0
        ungate_bonus = 2.00 if is_gated else 1.0
        score = velocity_roi * ungate_bonus * math.sqrt(seed_efficiency)

        check_url = (
            "READY_TO_LIST"
            if gate_status == "ALLOWED"
            else f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}"
        )

        candidates.append({
            "BCI_Item_No": bci_item,
            "UPC": upc,
            "ASIN": asin,
            "Brand": brand,
            "Category": cat_id,
            "Order_Role": order_role,
            "Product_Title": title,
            "Gate_Status": gate_status,
            "Seller_Central_Check_URL": check_url,
            "BCI_QOH": bci_qoh,
            "AMZ_Pack_Qty": amz_pack_qty,
            "BCI_Units_To_Order": bci_order_qty,
            "AMZ_Sellable_Units": final_amz_units,
            "True_AMZ_Unit_Cost": true_amz_unit_cost,
            "Line_Total_Cost": line_cost,
            "Buy_Box": round(buy_box, 2),
            "True_Net_Profit_Unit": true_net_profit,
            "Expected_Total_Profit": expected_profit,
            "True_ROI_Pct": round(true_roi * 100, 1),
            "Est_Days_To_Sell": est_days_to_sell,
            "Portfolio_Score": round(score, 4),
        })

    selected = []
    selected_asins: set[str] = set()
    seen_brands: dict[str, int] = {}
    seen_categories: set[str] = set()
    spent = 0.0

    # PASS 1: Prioritize distinct Brands AND new Categories first until target_unlocks (10+) is reached
    remaining = sorted(candidates, key=lambda x: x["Portfolio_Score"], reverse=True)
    while remaining and spent < budget:
        best_idx = None
        best_key = None
        for idx, item in enumerate(remaining):
            b_key = item["Brand"].upper()
            if seen_brands.get(b_key, 0) >= 1:
                continue
            if spent + item["Line_Total_Cost"] > budget:
                continue
            is_new_cat = 1 if item["Category"] not in seen_categories else 0
            # Favor new categories first while building the 10+ brand/category unlock set
            rank_tuple = (is_new_cat if len(seen_brands) < target_unlocks else 0, item["Portfolio_Score"])
            if best_key is None or rank_tuple > best_key:
                best_key = rank_tuple
                best_idx = idx
        if best_idx is None:
            break
        chosen = remaining.pop(best_idx)
        selected.append(chosen)
        selected_asins.add(chosen["ASIN"])
        b_key = chosen["Brand"].upper()
        seen_brands[b_key] = 1
        seen_categories.add(chosen["Category"])
        spent += chosen["Line_Total_Cost"]

    # PASS 2: Fill remaining budget up to ~$5,000 with top-scoring 2nd SKUs per brand (30d stock max)
    if max_per_brand > 1 and spent < budget:
        for item in sorted(candidates, key=lambda x: x["Portfolio_Score"], reverse=True):
            if item["ASIN"] in selected_asins:
                continue
            b_key = item["Brand"].upper()
            if seen_brands.get(b_key, 0) >= max_per_brand:
                continue
            if spent + item["Line_Total_Cost"] <= budget:
                selected.append(item)
                selected_asins.add(item["ASIN"])
                seen_brands[b_key] = seen_brands.get(b_key, 0) + 1
                seen_categories.add(item["Category"])
                spent += item["Line_Total_Cost"]

    with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
        if selected:
            w = csv.DictWriter(f, fieldnames=list(selected[0].keys()))
            w.writeheader()
            w.writerows(selected)

    total_profit = sum(x["Expected_Total_Profit"] for x in selected)
    ungate_count = sum(1 for x in selected if x["Gate_Status"] != "ALLOWED")
    print(f"\n=== TRUE-ECONOMICS BCI 10+ BRAND/CATEGORY UNLOCK PORTFOLIO (${budget:,.2f} Budget | {target_days}d Cap) ===")
    print(
        f"Unlocked Coverage: {len(selected)} SKUs across {len(seen_brands)} DISTINCT BRANDS & {len(seen_categories)} CATEGORIES "
        f"(Target: {target_unlocks}+ unlocks | Filtered: {skipped['pack_or_margin']} pack/margin, "
        f"{skipped['high_unit_consumable']} pet-consumables, {skipped['expensive_seed']} >${max_ungate_seed_cost:.0f}-seed, "
        f"{skipped['out_of_stock']} OOS, {skipped['not_eligible']} NOT_ELIGIBLE)"
    )
    print(f"Total PO Spend: ${spent:,.2f} (${budget - spent:,.2f} buffer)")
    print(f"Expected Net Profit: ${total_profit:,.2f} ({(total_profit / max(1, spent)) * 100:.1f}% true blended ROI)")
    print(f"Items Needing Seller Central Click-Check: {ungate_count}")
    print(f"Saved -> {OUT_CSV}\n")
    for idx, s in enumerate(selected, 1):
        print(
            f"{idx:2d}. {s['ASIN']} | {s['Brand'][:15]:<15} | Cat:{s['Category'][:10]:<10} | "
            f"AMZ_Qty:{s['AMZ_Sellable_Units']:2d} (BCI:{s['BCI_Units_To_Order']:3d}, QOH:{s['BCI_QOH']:3d}) | "
            f"Cost:${s['Line_Total_Cost']:6.2f} | Profit:${s['Expected_Total_Profit']:6.2f} ({s['True_ROI_Pct']}%) | {s['Order_Role']}"
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--budget", type=float, default=5000.0, help="Total dollar budget for this BCI PO (default 5000)")
    p.add_argument("--max-sku-share", type=float, default=0.22, help="Max fraction of budget per SKU (default 22%)")
    p.add_argument("--days", type=int, default=30, help="Max days of supply for standard restocks (default 30)")
    p.add_argument("--target-unlocks", type=int, default=12, help="Minimum distinct brands/categories to unlock first (default 12)")
    p.add_argument("--max-per-brand", type=int, default=2, help="Max SKUs per brand after 10+ unlock pass (default 2)")
    p.add_argument("--max-seed-cost", type=float, default=350.0, help="Max dollar spend for a 10-unit ungating seed SKU (default 350)")
    args = p.parse_args()
    optimize_order(
        args.budget,
        args.max_sku_share,
        args.days,
        args.target_unlocks,
        args.max_per_brand,
        args.max_seed_cost,
    )
