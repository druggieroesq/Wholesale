#!/usr/bin/env python3
"""
Contarmarket Catalog Spreadsheet Ingestor (CSV / XLSX)
- Named ingest_contarmarket_catalog.py so weekly_catalog_refresh.py auto-discovers it every 7 days.
- Accepts an explicit filepath OR automatically scans /app/data/catalogs/wholesale_catalogs/incoming/*contar*.
- Auto-maps Contarmarket catalog export columns (UPC, SKU, Brand, Title, Pack Qty, Regular/ContarPlus Price).
- Enforces the $500/mo Our-Share viability gate and pushes 40-col rows to Code.gs v20.51.
"""

import argparse
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional
import pandas as pd
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "")
INCOMING_DIR = Path("/app/data/catalogs/wholesale_catalogs/incoming")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


def parse_float(val: Any) -> float:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return 0.0
    cleaned = re.sub(r"[^0-9.]", "", str(val))
    try:
        return float(cleaned) if cleaned else 0.0
    except ValueError:
        return 0.0


def parse_pack_qty(row: pd.Series, title: str) -> int:
    for col in row.index:
        c_low = str(col).lower()
        if any(k in c_low for k in ["pack", "case", "qty", "units_per", "count"]):
            v = int(parse_float(row[col]))
            if 1 <= v <= 144:
                return v
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs)\b", title, re.I)
    if m:
        v = int(m.group(1))
        if 1 <= v <= 144:
            return v
    return 1


def pick_column(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    norm_map = {re.sub(r"[^a-z0-9]", "", str(c).lower()): c for c in df.columns}
    for cand in candidates:
        key = re.sub(r"[^a-z0-9]", "", cand.lower())
        if key in norm_map:
            return norm_map[key]
    for cand in candidates:
        key = re.sub(r"[^a-z0-9]", "", cand.lower())
        for norm_col, orig_col in norm_map.items():
            if key in norm_col:
                return orig_col
    return None


def fetch_keepa_by_upcs(upcs: List[str]) -> Dict[str, Dict[str, Any]]:
    if not KEEPA_API_KEY or not upcs:
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(upcs), 50):
        batch = upcs[i : i + 50]
        params = {
            "key": KEEPA_API_KEY,
            "domain": 1,
            "code": ",".join(batch),
            "stats": 90,
            "buybox": 1,
        }
        try:
            resp = requests.get("https://api.keepa.com/product", params=params, timeout=30)
            resp.raise_for_status()
            payload = resp.json()
            for prod in payload.get("products") or []:
                asin = str(prod.get("asin") or "").strip().upper()
                if not asin:
                    continue
                stats = prod.get("stats") or {}
                current = stats.get("current") or []
                avg90 = stats.get("avg90") or []
                bb_cents = (
                    current[18]
                    if len(current) > 18 and current[18] and current[18] > 0
                    else (current[1] if len(current) > 1 and current[1] and current[1] > 0 else 0)
                )
                avg90_cents = avg90[18] if len(avg90) > 18 and avg90[18] and avg90[18] > 0 else bb_cents
                bsr = current[3] if len(current) > 3 and current[3] and current[3] > 0 else 0
                fba_sellers = max(0, int(stats.get("offerCountFBA") or 0))
                fbm_sellers = max(0, int(stats.get("offerCountFBM") or 0))
                monthly_sold = prod.get("monthlySold") or 0
                drops_90 = stats.get("salesRankDrops90") or 0
                fba_fees = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
                record = {
                    "asin": asin,
                    "title": prod.get("title") or "",
                    "brand": prod.get("brand") or "",
                    "category": (prod.get("categoryTree") or [{}])[0].get("name", ""),
                    "buy_box_price": round(bb_cents / 100.0, 2),
                    "avg90_bb": round(avg90_cents / 100.0, 2),
                    "sales_rank": int(bsr),
                    "competitive_fba": fba_sellers,
                    "fbm_sellers": fbm_sellers,
                    "total_sellers": fba_sellers + fbm_sellers,
                    "monthly_velocity": int(monthly_sold),
                    "drops_90": int(drops_90),
                    "fba_fee": round(fba_fees / 100.0, 2) if fba_fees > 0 else 0.0,
                }
                for code_field in ("upcList", "eanList"):
                    for c in prod.get(code_field) or []:
                        nc = normalize_upc(c)
                        if nc:
                            out[nc] = record
        except Exception as exc:
            print(f"[WARN] Keepa batch failed: {exc}")
        time.sleep(0.5)
    return out


def load_catalog(filepath: str) -> pd.DataFrame:
    if filepath.lower().endswith((".xlsx", ".xls")):
        xls = pd.ExcelFile(filepath)
        return pd.read_excel(filepath, sheet_name=xls.sheet_names[0])
    return pd.read_csv(filepath)


def resolve_catalog_files(explicit_path: Optional[str]) -> List[str]:
    if explicit_path:
        return [explicit_path]
    if not INCOMING_DIR.exists():
        return []
    return sorted(
        [
            str(p)
            for p in INCOMING_DIR.iterdir()
            if p.is_file()
            and "contar" in p.name.lower()
            and p.suffix.lower() in (".csv", ".xlsx", ".xls")
        ]
    )


def process_catalog_file(filepath: str, args: argparse.Namespace) -> None:
    print(f"[INFO] Processing Contarmarket catalog: {filepath}")
    df = load_catalog(filepath)
    upc_col = pick_column(df, ["upc", "barcode", "ean", "gtin"])
    sku_col = pick_column(df, ["sku", "item_code", "code", "model"])
    title_col = pick_column(df, ["title", "product_name", "description", "name"])
    brand_col = pick_column(df, ["brand", "manufacturer", "vendor"])
    reg_price_col = pick_column(df, ["price", "regular_price", "wholesale_price", "pack_price", "cost"])
    plus_price_col = pick_column(df, ["contarplus", "member_price", "plus_price", "vip_price"])
    stock_col = pick_column(df, ["stock", "available", "qty_available", "inventory", "status"])

    if not upc_col or not reg_price_col:
        print(f"[WARN] Skipping {filepath}: missing UPC or Price column. Found: {list(df.columns)}")
        return

    catalog_rows: List[Dict[str, Any]] = []
    for _, row in df.iterrows():
        upc = normalize_upc(row.get(upc_col))
        if not upc:
            continue
        if stock_col:
            st_val = str(row.get(stock_col) or "").strip().lower()
            if st_val in ("0", "out of stock", "sold out", "false", "no"):
                continue

        title = str(row.get(title_col) or "").strip() if title_col else ""
        brand = str(row.get(brand_col) or "").strip() if brand_col else ""
        sku = str(row.get(sku_col) or "").strip() if sku_col else ""
        pack_qty = parse_pack_qty(row, title)

        reg_pack_price = parse_float(row.get(reg_price_col))
        plus_pack_price = parse_float(row.get(plus_price_col)) if plus_price_col else 0.0
        base_pack_price = plus_pack_price if (args.contarplus and plus_pack_price > 0) else reg_pack_price
        if base_pack_price <= 0:
            continue

        net_pack_cost = base_pack_price * (1.0 - args.contarpay_credit)
        single_unit_cost = (net_pack_cost / pack_qty) + args.inbound_per_unit

        catalog_rows.append({
            "upc": upc,
            "sku": sku,
            "title": title,
            "brand": brand,
            "pack_qty": pack_qty,
            "base_pack_price": base_pack_price,
            "single_unit_cost": round(single_unit_cost, 4),
        })

    print(f"[INFO] Loaded {len(catalog_rows)} valid Contarmarket UPC rows. Querying Keepa...")
    keepa_map = fetch_keepa_by_upcs([r["upc"] for r in catalog_rows])
    print(f"[INFO] Matched {len(keepa_map)} UPCs to Amazon ASINs.")

    qualified_leads: List[Dict[str, Any]] = []
    for item in catalog_rows:
        kp = keepa_map.get(item["upc"])
        if not kp or kp["buy_box_price"] < 12.0:
            continue

        amz_title = kp["title"] or item["title"]
        m_amz = re.search(r"(\d+)\s*[- ]*(?:pack|pk|count|ct|pcs|set|bundle)\b", amz_title, re.I)
        amz_pack = int(m_amz.group(1)) if m_amz and int(m_amz.group(1)) <= 48 else 1
        landed_bundle_cogs = round(item["single_unit_cost"] * amz_pack, 2)

        bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
        if landed_bundle_cogs >= bb:
            continue

        ref_fee = bb * 0.15
        fba_fee = kp["fba_fee"] if kp["fba_fee"] > 0 else max(3.50, bb * 0.18)
        net_profit = round(bb - ref_fee - fba_fee - landed_bundle_cogs, 2)
        if net_profit <= 0:
            continue

        roi_pct = (net_profit / landed_bundle_cogs) * 100.0
        if roi_pct < 15.0 or roi_pct > 350.0:
            continue

        vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
        our_share = round(vel / (kp["competitive_fba"] + 1), 1)
        our_monthly_profit = round(our_share * net_profit, 2)
        if our_share < 10.0 or our_monthly_profit < 500.0:
            continue

        qualified_leads.append({
            "asin": kp["asin"],
            "title": amz_title,
            "brand": kp["brand"] or item["brand"],
            "category": kp["category"],
            "pack_count": amz_pack,
            "monthly_velocity": vel,
            "competitive_fba": kp["competitive_fba"],
            "fbm_sellers": kp["fbm_sellers"],
            "total_sellers": kp["total_sellers"],
            "sales_rank": kp["sales_rank"],
            "days_to_fba": 7,
            "buy_box_price": bb,
            "avg90_bb": kp["avg90_bb"],
            "wholesale_cost": landed_bundle_cogs,
            "vendor_unit_cost": round(item["single_unit_cost"], 2),
            "vendor": "Contarmarket",
            "notes": (
                f"CONTARMARKET SKU {item['sku']} (UPC {item['upc']}) | "
                f"${item['single_unit_cost']:.2f}/unit x {amz_pack}-pk = ${landed_bundle_cogs:.2f} COGS | "
                f"{roi_pct:.1f}% ROI | ${our_monthly_profit:,.0f}/mo Our Share (Commercial Invoice — Verify Gating)"
            ),
        })

    print(f"[INFO] {len(qualified_leads)} leads passed the $500/mo Our-Share gate.")
    if args.dry_run or not qualified_leads:
        return

    for i in range(0, len(qualified_leads), 100):
        chunk = qualified_leads[i : i + 100]
        is_last = (i + 100) >= len(qualified_leads)
        resp = requests.post(
            WEBHOOK_URL,
            json={"action": "APPEND_LEADS", "leads": chunk, "skip_sync": not is_last},
            timeout=60,
        )
        print(f"[POST] Batch {i // 100 + 1}: {resp.text[:200]}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Contarmarket CSV/XLSX catalog into pipeline")
    parser.add_argument("filepath", nargs="?", default=None, help="Optional path to Contarmarket CSV or XLSX file")
    parser.add_argument(
        "--no-contarplus",
        action="store_false",
        dest="contarplus",
        default=True,
        help="Use regular price instead of ContarPlus+",
    )
    parser.add_argument("--contarpay-credit", type=float, default=0.02, help="Extra ACH/Zelle credit (default 0.02 = 2%)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Est. inbound shipping/prep per unit ($)")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    files = resolve_catalog_files(args.filepath)
    if not files:
        print(f"[INFO] No Contarmarket catalog files found in {INCOMING_DIR}; skipping until catalog is uploaded.")
        return

    for fpath in files:
        process_catalog_file(fpath, args)


if __name__ == "__main__":
    main()
