#!/usr/bin/env python3
"""
tools/multipack_reverse_upc_hunter.py (v4.1 — Word-Boundary Blocklist + Safe Upsert + Keepa Priority)
-----------------------------------------------------------------------------------------------------
1. UPC lookup      : find the Amazon listings for each catalog item.
2. Family expansion: pull sibling pack sizes (same flavor/color/size) from the variation parent.
3. Screen          : true pack cost, Amazon out of stock, few new offers.
4. Verify          : finalists only, fetch live offers and count real FBA sellers.
Output: ranked CSV (PASS / REVIEW / REJECT). The deals DB is written only with --write-db.

Upgrades in v4.1:
- Upgrades `blocked_brand()` to exact match or word-boundary regex (`\b...\b`) on normalized brand only.
- Preserves safe `ON CONFLICT(asin) DO UPDATE` in `write_db()` (only touches ACTIVE / QUARANTINED_PACK_CHECK
  and never modifies FINALIZED rows).
- Integrates `yield_if_catalog_priority` before Keepa API calls.
"""
import argparse
import csv
import fcntl
import json
import logging
import os
import re
import sqlite3
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] MultipackHunter: %(message)s")
log = logging.getLogger("MultipackHunter")

try:
    from tools.keepa_priority import yield_if_catalog_priority
except Exception:
    def yield_if_catalog_priority(_logger=None):
        return None

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"
DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
KEY = (os.getenv("KEEPA_API_KEY") or "").strip()
LOCK = Path("/tmp/multipack_reverse_upc_hunter.lock")
EXCLUDED = ("ZORO", "MIDLAND")
SKIP_FILES = {f"{s}_normalized.parquet" for s in ("atlantic", "jb", "global", "lollicup", "motion", "midland", "midland_metal")}

STRONG = [r"\b(?:pack|bundle|lot|case)\s+of\s+(\d{1,4})\b",
          r"(?<![\d./])\b(\d{1,4})\s*-?\s*(?:packs?|pk)\b",
          r"\b(?:qty|quantity)\s*[:\-]?\s*(\d{1,4})\b"]
WEAK = [r"\b(?:set|box)\s+of\s+(\d{1,4})\b",
        r"(?<![\d./])\b(\d{1,4})\s*-?\s*(?:ct|count|pcs?|pieces?)\b",
        r"\b(\d{1,4})\s*(?:/|per\s+)(?:case|cs|box|bx|pack|pk)\b"]
QTY_DIMENSION = re.compile(r"count|quantity|pack|number of items", re.I)


def counts(text, patterns):
    out = {int(m.group(1)) for p in patterns for m in re.finditer(p, text or "", re.I) if int(m.group(1)) > 1}
    if patterns is STRONG and re.search(r"\btwin[\s-]?pack\b", text or "", re.I):
        out.add(2)
    return out


def norm_brand(text):
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(c for c in s if unicodedata.category(c) != "Mn").upper()
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s.replace("'", "").replace("\u2019", "").replace(".", ""))
    return re.sub(r"\s+", " ", s).strip()


def norm_upc(val):
    s = str(val or "").strip()
    if s.endswith(".0"):
        s = s[:-2]
    d = re.sub(r"\D", "", s)
    if len(set(d)) <= 1:
        return ""
    if len(d) == 14 and d.startswith("00"):
        d = d[2:]
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    elif len(d) == 11:
        d = "0" + d
    return d if len(d) in (12, 13, 14) else ""


def num(val, default=0.0):
    try:
        v = float(str(val).replace("$", "").replace(",", ""))
        return v if v == v else default  # reject NaN
    except (TypeError, ValueError):
        return default


def load_blocked():
    out = set()
    for p in (DATA_DIR / "ip_blocklist.json", ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        raw = json.loads(p.read_text(encoding="utf-8"))  # a broken blocklist must stop the run
        if isinstance(raw, list):
            raw = {"brands": raw}
        out |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if b}
        for e in raw.get("brands", []):
            if isinstance(e, str) and e.strip():
                out.add(norm_brand(e))
            elif isinstance(e, dict) and e.get("status") == "PERMANENT_BLOCK":
                out.add(norm_brand(e.get("brand")))
    return out - {""}


def blocked_brand(brand, blocked):
    """v4.1: Exact match or word-boundary regex on normalized brand only."""
    b = norm_brand(brand)
    if len(b) < 2 or b in blocked:
        return True
    return any(
        len(x) >= 4 and (b == x or re.search(rf"\b{re.escape(x)}\b", b))
        for x in blocked
    )


def load_catalog(vendors, per_vendor, cost_is, seen):
    allowed = [v.strip().upper() for v in vendors if v.strip()]
    rows = {}
    for f in sorted(INDEXED_DIR.glob("*_normalized.parquet")):
        if f.name in SKIP_FILES:
            continue
        try:
            df = pd.read_parquet(f)
        except Exception as e:
            log.warning(f"Unreadable catalog {f.name}: {e}")
            continue
        if df.empty or "vendor" not in df.columns:
            continue
        vendor = str(df["vendor"].iloc[0]).strip().upper()
        if any(x in vendor for x in EXCLUDED) or (allowed and not any(a in vendor or vendor in a for a in allowed)):
            continue
        added = 0
        for r in df.to_dict("records"):
            if added >= per_vendor:
                break
            upc = next((u for c in ("upc", "upc_raw", "upc_gtin14", "gtin14") if (u := norm_upc(r.get(c)))), "")
            cost = num(r.get("wholesale_cost")) or num(r.get("unit_cost"))
            if not upc or cost <= 0.05 or upc in seen:
                continue
            if cost_is == "case":
                cost /= max(1.0, num(r.get("pack_qty"), 1.0))
            offer = {"vendor": vendor, "upc": upc, "cost": round(cost, 4), "title": str(r.get("title") or ""),
                     "brand": str(r.get("brand") or ""), "mpn": str(r.get("mpn") or r.get("sku") or ""),
                     "url": str(r.get("direct_url") or "")}
            added += upc not in rows
            if upc not in rows or cost < rows[upc]["cost"]:
                rows[upc] = offer  # cheapest supplier among those loaded
    return rows


def keepa(params, est_tokens):
    """One /product call behind the free /token gate. None means the request failed."""
    for attempt in range(1, 6):
        yield_if_catalog_priority(log)
        try:
            t = requests.get("https://api.keepa.com/token", params={"key": KEY}, timeout=15).json()
            left, rate = int(t.get("tokensLeft", 0)), max(1, int(t.get("refillRate", 20)))
            target = min(est_tokens + 5, rate * 60)
            if left < target:
                wait = min(900, (target - left) / rate * 60 + 2)
                log.info(f"Waiting {wait:.0f}s for Keepa tokens ({left}/{target})")
                time.sleep(wait)
            r = requests.get("https://api.keepa.com/product",
                             params={"key": KEY, "domain": 1, "stats": 90, "history": 0, **params}, timeout=90)
            if r.status_code == 429:
                time.sleep(30 * attempt)
                continue
            r.raise_for_status()
            return r.json().get("products") or []
        except Exception as e:
            log.warning(f"Keepa error ({attempt}/5): {type(e).__name__}")  # message may contain the key
            time.sleep(5 * attempt)
    return None


def chunks(seq, n):
    seq = list(seq)
    return (seq[i:i + n] for i in range(0, len(seq), n))


def stat(p, key, idx):
    arr = (p.get("stats") or {}).get(key) or []
    return arr[idx] if idx < len(arr) and isinstance(arr[idx], (int, float)) else -1


def family_key(variation):
    """Variation attributes with the quantity part removed: equal keys = same item, different pack."""
    key = []
    for a in variation.get("attributes") or []:
        dim, val = str(a.get("dimension") or ""), str(a.get("value") or "")
        if QTY_DIMENSION.search(dim):
            continue
        val = re.sub(r"\(?\s*(?:pack|case|set)\s+of\s+\d+\s*\)?|\b\d+\s*-?\s*(?:packs?|pk)\b", "", val, flags=re.I)
        key.append((dim.lower(), val.strip(" ,()-").lower()))
    return tuple(sorted(key))


def discover(rows, batch):
    """Returns ({asin: (product, catalog_row)}, scanned_upcs)."""
    found, scanned = {}, []
    for chunk in chunks(rows, batch):
        products = keepa({"code": ",".join(chunk)}, len(chunk))
        if products is None:
            break
        scanned += chunk
        for p in products:
            codes = {norm_upc(c) for c in (p.get("upcList") or []) + (p.get("eanList") or [])}
            hit = next((rows[c] for c in codes if c in rows), None)
            if hit and p.get("asin"):
                found[p["asin"]] = (p, hit)

    parents = {p["parentAsin"] for p, _ in found.values() if p.get("parentAsin")}
    wanted = {}
    for chunk in chunks(parents, batch):
        for parent in keepa({"asin": ",".join(chunk)}, len(chunk)) or []:
            variations = {v["asin"]: v for v in parent.get("variations") or []}
            for asin, (p, row) in list(found.items()):
                if p.get("parentAsin") != parent.get("asin") or asin not in variations:
                    continue
                key = family_key(variations[asin])
                for sib, v in variations.items():
                    if sib not in found and family_key(v) == key:
                        wanted[sib] = row
    for chunk in chunks(wanted, batch):
        for p in keepa({"asin": ",".join(chunk)}, len(chunk)) or []:
            if p.get("asin") in wanted:
                found[p["asin"]] = (p, wanted[p["asin"]])
    log.info(f"{len(found)} listings found ({len(wanted)} sibling pack sizes added)")
    return found, scanned


def pack_multiplier(p, row):
    """(catalog units per Amazon sale, doubt). Multiplier None = cannot be priced."""
    title, cat = p.get("title") or "", row["title"]
    amz, sup = counts(title, STRONG), counts(cat, STRONG)
    if len(amz) > 1 or len(sup) > 1:
        return None, "conflicting pack counts"
    a, c = next(iter(amz), 1), next(iter(sup), 1)
    if a % c:
        return None, f"Amazon {a}-pack cannot be built from supplier {c}-packs"
    doubt = ""
    meta = max(p.get("numberOfItems") or 0, p.get("packageQuantity") or 0)
    if not amz:
        weak = counts(title, WEAK)
        if (weak or meta > 1) and weak != counts(cat, WEAK):
            doubt = f"possible multipack not stated clearly (metadata={meta}, title={sorted(weak)})"
    elif meta > 1 and meta != a:
        doubt = f"title says {a}, Keepa metadata says {meta}"
    return a // c, doubt


def evaluate(p, row, singles, args):
    units, doubt = pack_multiplier(p, row)
    d = {"verdict": "REJECT", "reason": doubt, "asin": p["asin"], "title": (p.get("title") or "")[:180],
         "brand": p.get("brand") or row["brand"], "vendor": row["vendor"], "upc": row["upc"], "mpn": row["mpn"],
         "supplier_title": row["title"], "supplier_unit_cost": row["cost"], "units_per_sale": units,
         "url": row["url"], "score": 0.0}
    if units is None or (units < 2 and not args.include_singles):
        return d if units is None else None

    bb, avg = stat(p, "current", 18), stat(p, "avg90", 18)
    bb = bb if bb > 0 else stat(p, "current", 1)
    prices = [x / 100 for x in (bb, avg) if x > 0]
    price = min(prices) if prices and bb > 0 else 0.0
    ref = num(p.get("referralFeePercentage")) or num(p.get("referralFeePercent")) or 15.0
    fee = num((p.get("fbaFees") or {}).get("pickAndPackFee")) / 100
    fee_known = fee > 0
    if not fee_known:
        fee = round(max(3.50, price * 0.18), 2)
    weight = max(0, p.get("packageWeight") or 0)
    cogs = round(row["cost"] * units + args.prep_per_unit * units + args.inbound_per_lb * weight / 453.6, 2)
    net = round(price * (1 - ref / 100) - fee - cogs, 2)
    goods = row["cost"] * units

    sold = int(p.get("monthlySold") or 0)
    velocity, estimated = sold, False
    if not sold:
        drops = int((p.get("stats") or {}).get("salesRankDrops90") or 0)
        velocity, estimated = max(0, round(drops / 3)), True
    offers = stat(p, "current", 11)
    d.update(price=price, ref_pct=ref, fba_fee=fee, landed_cost=cogs, net_profit=net,
             roi_pct=round(net / cogs * 100, 1), cogs_pct=round(goods / price * 100, 1) if price else None,
             monthly_sales=velocity, new_offers=offers)

    fail = ("no live price" if price < 12 else
            "Amazon is in stock" if stat(p, "current", 0) > 0 else
            "offer count unknown" if offers < 0 else
            f"{offers} new offers" if offers > args.max_offers else
            f"COGS {goods / price:.0%} outside 15-75%" if not 0.15 <= goods / price <= 0.75 else
            f"net ${net:.2f}" if net < args.min_net else
            f"ROI {net / cogs:.0%}" if net / cogs * 100 < args.min_roi else
            f"only {velocity} sales/mo" if velocity < args.min_sales else "")
    if fail:
        d["reason"] = fail
        return d

    doubts = [doubt] if doubt else []
    if not fee_known:
        doubts.append("FBA fee is an estimate")
    if estimated and p.get("parentAsin"):
        doubts.append("sales estimated from rank shared by the whole variation family")
    single = singles.get((p.get("parentAsin"), row["upc"]))
    if single and units > 1 and 0 < weight < 0.6 * units * single:
        doubts.append(f"package too light for {units} units")
    d.update(verdict="CHECK_OFFERS", reason="; ".join(doubts))
    return d


def verify_offers(deals, args):
    """Replace the rough offer count with a live FBA seller count."""
    for chunk in chunks(deals, min(20, args.batch_size)):
        products = keepa({"asin": ",".join(d["asin"] for d in chunk), "offers": 20}, 7 * len(chunk))
        by_asin = {p.get("asin"): p for p in products or []}
        for d in chunk:
            p = by_asin.get(d["asin"]) or {}
            offers, order = p.get("offers"), p.get("liveOffersOrder")
            if not offers or order is None:
                d.update(verdict="REVIEW", reason="live offers unavailable")
                continue
            live = [offers[i] for i in set(order) if 0 <= i < len(offers) and offers[i].get("condition") == 1]
            fba = {o.get("sellerId") for o in live if o.get("isFBA")}
            fbm = {o.get("sellerId") for o in live if not o.get("isFBA")}
            d.update(fba_sellers=len(fba), fbm_sellers=len(fbm))
            if any(o.get("isAmazon") for o in live):
                d.update(verdict="REJECT", reason="Amazon has a live offer")
                continue
            if len(fba) > args.max_fba:
                d.update(verdict="REJECT", reason=f"{len(fba)} FBA sellers")
                continue
            share = d["monthly_sales"] / (len(fba) + 1)  # assumes an even split with you added
            d["your_monthly_profit"] = round(share * d["net_profit"], 2)
            d["units_to_buy_30d"] = round(share) * d["units_per_sale"]
            rising = max(0, stat(p, "current", 34) - stat(p, "avg90", 34)) if stat(p, "avg90", 34) >= 0 else 0
            d["score"] = round(d["your_monthly_profit"] / (1 + rising), 2)
            notes = [d["reason"]] if d["reason"] else []
            if d["your_monthly_profit"] < args.min_pool:
                d.update(verdict="REJECT", reason=f"your share only ${d['your_monthly_profit']:.0f}/mo")
                continue
            if rising:
                notes.append(f"FBA sellers rising (+{rising} vs 90-day average)")
            if len(live) <= 1:
                notes.append("one or no sellers: check brand restriction/gating")
            d.update(verdict="REVIEW" if notes else "PASS", reason="; ".join(notes))


def write_db(conn, deals):
    cols = {r[1] for r in conn.execute("PRAGMA table_info(verified_deals)")}
    now, done = datetime.now(timezone.utc).isoformat(), 0
    for d in deals:
        note = (f"[GUARD AUTO-PACK: {d['units_per_sale']}x ${d['supplier_unit_cost']:.2f} = "
                f"${d['supplier_unit_cost'] * d['units_per_sale']:.2f}] [HUNTER v4.1] "
                f"{d['fba_sellers']} FBA / {d['fbm_sellers']} FBM | Your share ${d['your_monthly_profit']:.2f}/mo")
        row = {"asin": d["asin"], "title": d["title"], "brand": norm_brand(d["brand"]), "vendor": d["vendor"],
               "mpn": d["mpn"], "upc": d["upc"], "wholesale_cost": d["landed_cost"], "buy_box_price": d["price"],
               "net_profit": d["net_profit"], "roi_pct": d["roi_pct"], "roi_percent": d["roi_pct"],
               "monthly_velocity": d["monthly_sales"], "monthly_profit_pool": round(d["monthly_sales"] * d["net_profit"], 2),
               "competitive_fba": d["fba_sellers"], "fbm_sellers": d["fbm_sellers"], "direct_url": d["url"],
               "notes": note, "status": "ACTIVE", "updated_at": now}
        use = [c for c in row if c in cols]
        sets = ",".join(f"{c}=excluded.{c}" for c in use if c != "asin")
        done += conn.execute(
            f"INSERT INTO verified_deals ({','.join(use)}) VALUES ({','.join('?' * len(use))}) "
            f"ON CONFLICT(asin) DO UPDATE SET {sets} "
            "WHERE verified_deals.status IN ('ACTIVE','QUARANTINED_PACK_CHECK') "
            "AND UPPER(COALESCE(verified_deals.notes,'')) NOT LIKE '%FINALIZED%'",
            [row[c] for c in use]).rowcount
    conn.commit()
    return done


def run(args):
    blocked = load_blocked()
    state = sqlite3.connect(DATA_DIR / "hunter_scan.db")
    state.execute("CREATE TABLE IF NOT EXISTS scanned (upc TEXT PRIMARY KEY, at REAL)")
    seen = {r[0] for r in state.execute("SELECT upc FROM scanned WHERE at > ?", (time.time() - args.rescan_days * 86400,))}
    rows = load_catalog(args.vendors.split(",") if args.vendors else [], args.max_per_vendor, args.cost_is, seen)
    log.info(f"{len(rows)} catalog UPCs to scan (supplier cost treated as per {args.cost_is})")
    if not rows:
        return []
    found, scanned = discover(rows, args.batch_size)

    singles = {}
    for p, row in found.values():
        if p.get("parentAsin") and pack_multiplier(p, row) == (1, "") and (p.get("packageWeight") or 0) > 0:
            singles[(p["parentAsin"], row["upc"])] = p["packageWeight"]

    conn = sqlite3.connect(DB_PATH, timeout=60)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    rejected = {r[0] for r in conn.execute("SELECT asin FROM rejected_asins")} if "rejected_asins" in tables else set()
    status = dict(conn.execute("SELECT asin, status FROM verified_deals")) if "verified_deals" in tables else {}

    deals = []
    for asin, (p, row) in found.items():
        if asin in rejected or blocked_brand(p.get("brand") or row["brand"], blocked):
            continue
        d = evaluate(p, row, singles, args)
        if d:
            d["existing_status"] = status.get(asin, "")
            deals.append(d)
    verify_offers([d for d in deals if d["verdict"] == "CHECK_OFFERS"], args)

    order = {"PASS": 0, "REVIEW": 1, "REJECT": 2}
    deals.sort(key=lambda d: (order[d["verdict"]], -d["score"]))
    out = DATA_DIR / f"multipack_opportunities_{datetime.now():%Y%m%d_%H%M%S}.csv"
    fields = ["verdict", "score", "asin", "title", "reason", "units_per_sale", "supplier_unit_cost", "landed_cost",
              "price", "ref_pct", "fba_fee", "net_profit", "roi_pct", "cogs_pct", "monthly_sales", "new_offers",
              "fba_sellers", "fbm_sellers", "your_monthly_profit", "units_to_buy_30d", "existing_status",
              "vendor", "brand", "mpn", "upc", "supplier_title", "url"]
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(deals)

    passed = [d for d in deals if d["verdict"] == "PASS"]
    log.info(f"{len(passed)} PASS | {sum(d['verdict'] == 'REVIEW' for d in deals)} REVIEW | report: {out}")
    stale = [d["asin"] for d in deals if d["existing_status"] == "ACTIVE" and d["verdict"] == "REJECT"]
    if stale:
        log.warning(f"Already ACTIVE in your DB but failing now, check before buying: {', '.join(stale)}")
    if args.write_db and "verified_deals" in tables:
        log.info(f"Wrote {write_db(conn, passed)} rows to verified_deals")
    conn.close()
    state.executemany("INSERT OR REPLACE INTO scanned VALUES (?, ?)", [(u, time.time()) for u in scanned])
    state.commit()
    state.close()
    return deals


def parser():
    a = argparse.ArgumentParser(description="Low-competition multipack finder v4.1")
    a.add_argument("--vendors", default="", help="comma-separated; blank = all")
    a.add_argument("--max-per-vendor", type=int, default=100)
    a.add_argument("--batch-size", type=int, default=25)
    a.add_argument("--cost-is", choices=("unit", "case"), default="unit",
                   help="'case' divides supplier cost by catalog pack_qty")
    a.add_argument("--max-offers", type=int, default=8, help="pre-screen: all new offers")
    a.add_argument("--max-fba", type=int, default=3, help="live FBA sellers allowed")
    a.add_argument("--min-sales", type=int, default=30)
    a.add_argument("--min-net", type=float, default=2.50)
    a.add_argument("--min-roi", type=float, default=30.0)
    a.add_argument("--min-pool", type=float, default=100.0, help="your estimated monthly profit")
    a.add_argument("--prep-per-unit", type=float, default=0.0)
    a.add_argument("--inbound-per-lb", type=float, default=0.0)
    a.add_argument("--rescan-days", type=int, default=7)
    a.add_argument("--include-singles", action="store_true")
    a.add_argument("--write-db", action="store_true")
    return a


def main():
    args = parser().parse_args()
    args.batch_size = max(1, min(100, args.batch_size))
    if not KEY:
        sys.exit("KEEPA_API_KEY missing")
    with open(LOCK, "w") as fp:
        try:
            fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            sys.exit("Another hunter is already running")
        run(args)


if __name__ == "__main__":
    main()
