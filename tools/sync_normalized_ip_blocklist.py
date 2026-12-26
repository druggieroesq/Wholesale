#!/usr/bin/env python3
"""
tools/sync_normalized_ip_blocklist.py (v20.70)
----------------------------------------------
1. Normalizes all brands via NFD accent-stripping (matching Code.gs stripAccentsUpper)
   so variants like LANCÔME -> LANCOME are caught deterministically.
2. Preserves the 2026.12.17 dict schema (`brands`, `bci_restricted_vendor_numbers`,
   `permanent_blocks`) instead of overwriting structured entries.
3. Uses word-boundary regex matching, WAL + 60s busy_timeout, ISO-8601 UTC timestamps,
   and NEVER modifies `PO #1 FINALIZED` or `FINALIZED` rows in `verified_deals`.
4. Loads `.env` so `DATA_DIR` / `DB_PATH` work cleanly from cron or CLI.
5. Prints the Top 30 IP-clean, multi-seller wholesale brands (num_sellers >= 2).
"""

import json
import os
import re
import sqlite3
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Set

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=False)

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"
DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
IP_FILE = DATA_DIR / "ip_blocklist.json"


def strip_accents_upper(s: str) -> str:
    if not s:
        return ""
    s = unicodedata.normalize("NFD", str(s))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def is_brand_blocked(brand: str, blocked_set: Set[str]) -> bool:
    nb = strip_accents_upper(brand)
    if not nb:
        return False
    if nb in blocked_set:
        return True
    return any(
        len(blk) >= 4 and re.search(rf"\b{re.escape(blk)}\b", nb)
        for blk in blocked_set
    )


FULL_PERMANENT_BLOCKS = {
    "20TH CENTURY STUDIOS", "365 BY WHOLE FOODS", "365 EVERYDAY VALUE", "3M",
    "8BITDO", "ABUS", "AC INFINITY", "ACANA", "ACDELCO", "ADAFRUIT", "ADDLON",
    "ADIDAS", "ADVANTAGE", "ADVANTAGE II", "ADVANTIX", "AFINA", "ALEXA",
    "ALITOVE", "ALL-CLAD", "ALLEN", "ALTERNA", "AMAZON", "AMAZON AWARE",
    "AMAZON BASICS", "AMAZON COLLECTION", "AMAZON COMMERCIAL",
    "AMAZON ELEMENTS", "AMAZON ESSENTIALS", "AMAZON FRESH", "AMAZON RENEWED",
    "AMAZONBASICS", "AMICO", "AMIKA", "ANASTASIA BEVERLY HILLS", "ANBOSON",
    "ANCHOR BAY", "ANDIS", "ANKER", "ANTARCTIC STAR", "ANYCUBIC", "AOBEN",
    "AOLEMI", "APEC WATER", "APEC WATER SYSTEMS", "APEX TOOL GROUP", "APLENTY",
    "APOQUEL", "APPLE", "AQARA", "AQUAHOMEGROUP", "ARANA", "ARCCAPTAIN",
    "ARDUINO", "ARLO", "ARMANI BEAUTY", "AROMAEUL", "ARROW VIDEO", "ASTROAI",
    "AUDIBLE", "AUGUST", "AUKEY", "AUXITO", "AVEDA", "AVON", "BABELIO",
    "BABESIDE", "BABYBJORN", "BABYLISSPRO", "BAMBU LAB", "BANDAI", "BANG",
    "BARBIE", "BASEUS", "BASIC CARE", "BATH & BODY WORKS", "BAUERFEIND",
    "BDELI", "BEATS", "BEETLES GEL POLISH", "BELKIN", "BENCHMADE", "BENEBONE",
    "BENEFIT", "BEYBLADE", "BIG AGNES", "BIG GREEN EGG", "BIOLAGE",
    "BIRKENSTOCK", "BLACK DIAMOND", "BLACK FLAG", "BLACKSTONE", "BLENDTEC",
    "BLINK", "BLUE BUFFALO", "BLUETTI", "BOEHRINGER INGELHEIM", "BONIDE",
    "BOPPY", "BOSE", "BOWFLEX", "BRAUN", "BRAVECTO", "BREVILLE", "BRIGHTECH",
    "BRIGHTOWN", "BRIOGEO", "BUCK KNIVES", "BULINA", "BUMBLE AND BUMBLE",
    "BURBERRY", "BUTTONED DOWN", "CAHAYA", "CALPHALON", "CAMELBAK",
    "CAMP CHEF", "CANON", "CAPITOL", "CAPSTAR", "CAR PASS", "CARAWAY",
    "CARE BEARS", "CARHARTT", "CARTERS", "CARTIER", "CASETIFY",
    "CASWELL-MASSEY", "CELSIUS", "CENGAGE", "CENGAGE LEARNING", "CERAVE",
    "CETAPHIL", "CHANEL", "CHEMICAL GUYS", "CHICCO", "CLINIQUE", "COACH",
    "COCOMELON", "COLOR WOW", "COLUMBIA", "COMFORTIS", "CONVERSE", "CORE 10",
    "CORSAIR", "COSLUS", "CRAFTSMAN", "CREALITY", "CREDELIO", "CROCS", "CROSS",
    "CRUCIAL", "DAILY RITUAL", "DAZZLE BRIGHT", "DEATH WISH", "DEEPLEE",
    "DEEPN", "DEKOPRO", "DENSO", "DEPSTECH", "DERMALOGICA", "DETROIT AXLE",
    "DEWALT", "DEWALT INDUSTRIAL", "DIABLO", "DIOR", "DISNEY", "DJI",
    "DONNER", "DOORES", "DR DENNIS GROSS", "DR BROWNS", "DR KELLYANN",
    "DR MARTENS", "DR SQUATCH", "DRIFT", "DRUNK ELEPHANT", "DRYBAR", "DUCKY",
    "DURAMIC 3D", "DYSON", "ECCPP", "ECHO", "ECOFLOW", "EERO", "EGO POWER",
    "ELANCO", "ELEGOO", "ELEMIS", "ELTAMD", "EMEET", "EMI", "ENFAMIL",
    "ENHANCE", "EPSON", "ERGOBABY", "ERYONE", "ESTEE LAUDER", "ESUN",
    "ETEKCITY", "EUFY", "EUFY SECURITY", "EUKANUBA", "EXTREMERATE", "EZVALO",
    "FANTTIK", "FASTENERS PLUS", "FENDER", "FENTY BEAUTY", "FESTOOL", "FIRE TV",
    "FISHER-PRICE", "FITBIT", "FLASHFORGE", "FLEX SEAL", "FLEX TAPE", "FLIR",
    "FLUKE", "FMHOTU", "FORIOUS", "FOSSIL", "FOX RACING", "FOXWELL",
    "FRESH ROASTED COFFEE", "FRESH STEP", "FRIDA BABY", "FRIDABABY",
    "FRISKIES", "FRONTGUARD", "FRONTLINE", "FUJIFILM", "FULL SHINE",
    "FUN KIDZ", "FUNKO", "FURMINATOR", "FURNULEM", "FUXION", "G-SHOCK",
    "GAMES WORKSHOP", "GARAGE-PRO", "GARMIN", "GATORADE", "GENERIC", "GERBER",
    "GHD", "GHOST", "GIGALUMI", "GIRO", "GLACEAU", "GLARRY",
    "GLOBAL INDUSTRIAL", "GLOSSIER", "GOAL ZERO", "GODIVA", "GOO GOO",
    "GOODTHREADS", "GOOGLE", "GOOLOO", "GOPRO", "GORILLA GRIP", "GOVEE",
    "GRACO", "GREENIES", "GREGORY", "GUCCI", "HAKKO", "HAMITOR", "HANOTIC",
    "HAPPY BABY", "HAPPY BELLY", "HARMAN KARDON", "HARTZ", "HASBRO",
    "HATCHBOX", "HATCHIMALS", "HAUSSE", "HEARTGARD", "HENCKELS", "HERBALIFE",
    "HERMES", "HEXCLAD", "HIBBENT", "HIKOKI", "HILLS SCIENCE DIET", "HILTI",
    "HIMS & HERS", "HOKA", "HOMEMORY", "HOMLAND", "HONDA", "HOT WHEELS", "HP",
    "HUSKY", "HUSQVARNA", "HYDRO FLASK", "HYPERICE", "HYPERX", "IAM8BIT",
    "IAMS", "ICARCOVER", "IGK", "IL MAKIAGE", "IMPORT", "INKBIRD", "INSTA360",
    "INTEL", "IROBOT", "IT COSMETICS", "ITS A 10", "ITRUSOU", "IXIRPRO",
    "JABRA", "JACKERY", "JACKSON PALMER", "JAKE SALES", "JANE IREDALE", "JBL",
    "JEAN PAUL GAULTIER", "JEAREY", "JELLYCAT", "JENGA", "JESVERTY", "JETBOIL",
    "JOBLIKEBREZ", "JOHN PAUL MITCHELL", "JOYDECO", "JOYIN", "K&N", "K18",
    "K9 ADVANTIX", "KAMADO JOE", "KATE SOMERVILLE", "KELTY", "KERASTASE",
    "KERSHAW", "KEVIN MURPHY", "KEYSIGHT", "KIEHLS", "KINDER BUENO", "KINDLE",
    "KINGSTON", "KKBESTPACK", "KOBALT", "KODAK", "KONAMI", "KONELIA", "KONG",
    "KOOTETA", "LA ROCHE-POSAY", "LANCOME", "LARK & RO", "LAURA GELLER",
    "LAURA MERCIER", "LE CREUSET", "LEAPFROG", "LEATHERMAN", "LEGO", "LEMICT",
    "LENOVO", "LEO JAYMZ", "LEPRO", "LEVIS", "LG", "LIFEPROOF", "LIFESTRAW",
    "LIFEVAC", "LIMITED RUN", "LINDT", "LINKIND", "LIONMAX", "LITTMANN",
    "LIVING PROOF", "LOGITECH", "LOREX", "LOUIS VUITTON", "LULULEMON",
    "MAC COSMETICS", "MADISON REED", "MAGIC: THE GATHERING",
    "MAISON FRANCIS KURKDJIAN", "MAKEUP ERASER", "MAKITA", "MAMA BEAR",
    "MANDUKA", "MANSCAPED", "MAONO", "MARMOT", "MARSHALL", "MARVEL", "MATRIX",
    "MATTEL", "MAXTITE", "MDS", "MEDELA", "MEDIK8", "MEGA BLOKS", "MEITE",
    "MEOW MIX", "MERACH", "MERRICK", "META QUEST", "METABO",
    "METAL SPACERS ONLINE", "MICHAEL KORS", "MICHAEL TODD", "MICOMLAN",
    "MICROSOFT", "MIGHTY FASTENERS", "MIKA3D", "MILWAUKEE", "MIRACLE-GRO",
    "MOBIL 1", "MOBILE FIDELITY SOUND LAB", "MOMCOZY", "MONOPOLY", "MONSTER",
    "MOON AND BACK", "MOPAR", "MOPHIE", "MOROCCANOIL", "MOTORCRAFT", "MUGEASY",
    "MUZOJET", "NAACOO", "NANIT", "NARS", "NATURELO", "NATURES CRAFT",
    "NECESSAIRE", "NERF", "NESPRESSO", "NEST", "NEW BALANCE", "NEXGARD", "NGK",
    "NIKE", "NIKON", "NINTENDO", "NIOXIN", "NORDICTRACK", "NUTRAFOL",
    "NUTRICOST", "NUTRO", "OAKLEY", "OBAGI MEDICAL", "OCEANBROAD", "OFF!",
    "OLAPLEX", "OLIGHT", "OLIVE YOUNG", "OLIVIA GARDEN", "ONEISALL", "OONI",
    "OPI", "ORAL-B", "ORIBE", "ORIJEN", "ORTHO", "OSLTWI", "OSPREY", "OTTERBOX",
    "OUAI", "OUR PLACE", "OURA", "OUTDOORMASTER", "OVERTURE", "OWALA", "OWLET",
    "OXILAM", "PARAMOUNT", "PARTICLE", "PATAGONIA", "PAUL MITCHELL",
    "PAULAS CHOICE", "PAW PATROL", "PEDIGREE", "PELOTON", "PERRICONE MD",
    "PESRAE", "PETZL", "PHILIPS HUE", "PHILIPS SONICARE", "PHILTOP", "PHOMEMO",
    "PINZON", "PLAY-DOH", "PLAYSTATION", "PM STUDIOS", "POKEMON", "POLAROID",
    "POLYMAKER", "POPSOCKETS", "POR PRODUCTS", "POR-15", "POWGRN", "PRADA",
    "PRESTONE", "PRIME HYDRATION", "PROBRICO", "PRUSA", "PULLUTY", "PUMA",
    "PUREOLOGY", "PURINA", "QENOVO", "QPAU", "QUNTIS", "R+CO", "RAID",
    "RALPH LAUREN FRAGRANCES", "RAM MOUNTS", "RASPBERRY PI", "RAY-BAN", "RAZER",
    "RED BULL", "REDKEN", "REEBOK", "REEF ENTERTAINMENT", "RENPHO", "REOLINK",
    "RESMED", "RHINO USA", "RHODE", "RIDGID", "RING", "RIVET",
    "RK ROYAL KLUDGE", "ROBLOX", "ROBOROCK", "ROKU", "ROLEX", "ROOMBA",
    "ROSSETTA", "ROUNDUP", "ROYAL CANIN", "RUFFWEAR", "RUSSELL STOVER", "RYOBI",
    "SAMSUNG", "SANDISK", "SAWSTOP", "SCIENCE DIET", "SCITOO", "SCOTTS",
    "SEAGATE", "SEALIGHT", "SEBASTIAN", "SEES CANDIES", "SEIKO", "SELTERM",
    "SENNHEISER", "SERESTO", "SESAME STREET", "SG TZH", "SHEBA", "SHISEIDO",
    "SHOUT! FACTORY", "SHURE", "SIGLENT", "SIGNIFY", "SIMILAC", "SIMPARICA",
    "SIMPLE JOYS BY CARTERS", "SIMPLE MODERN", "SIMPLISAFE", "SIRAYA TECH",
    "SK-II", "SKECHERS", "SKINCEUTICALS", "SKIP HOP", "SKULL SHAVER",
    "SNAP-ON", "SODASTREAM", "SOL DE JANEIRO", "SOLIMO", "SOLO STOVE", "SOLPEX",
    "SONOS", "SONY", "SONY MUSIC", "SONY PICTURES", "SOPOBY", "SPARKFUN",
    "SPARTAN INDUSTRIAL", "SPIGEN", "SPOTTED ZEBRA", "SPYDERCO",
    "SQUISHMALLOWS", "STAHLWILLE", "STANLEY", "STANLEY BLACK & DECKER",
    "STAR WARS", "STEELSERIES", "STIHL", "STOCK YOUR HOME", "STOKKE",
    "STONE & BEAM", "STTORABOKS", "STUDIOCANAL", "SUMMIT HYDRAULICS", "SUNLU",
    "SWITCHBOT", "TABLETOP KING", "TAPIX", "TARTE", "TASTE OF THE WILD",
    "TATCHA", "TECBEARS", "TEKTRONIX", "TEMPPRO", "TEMPTATIONS",
    "THE AMAZING WHIP-IT", "THE BODY SHOP", "THE NORTH FACE", "THE ORDINARY",
    "THERABODY", "THERAGUN", "THERM-A-REST", "THERMOMAVEN", "THULE",
    "TIDY CATS", "TILE", "TIMBERLAND", "TINECO", "TOM FORD", "TONKA", "TONOR",
    "TOO FACED", "TOPDON", "TORO", "TOTOLY JAKE", "TOYOTA", "TPOB", "TRAEGER",
    "TRANSFORMERS", "TROY LEE DESIGNS", "TRUESEAMOSS", "TULA", "TUPPERWARE",
    "UBIQUITI", "UGG", "UGREEN", "ULTIMATE EARS", "UNDER ARMOUR", "UNIVERSAL",
    "UNIVERSAL MUSIC GROUP", "UNIVERSAL PICTURES", "URBAN DECAY",
    "UTOPIA TOWELS", "VALVOLINE", "VANS", "VEKEN", "VERSACE", "VEVOR",
    "VICTORINOX", "VIKTOR&ROLF", "VIRBAC", "VIRGIN", "VITAMIX", "VOXELAB",
    "WAG", "WARHAMMER", "WARNER BROS", "WARNER HOME VIDEO", "WATERDROP",
    "WAVYTALK", "WEATHERTECH", "WEBER", "WEBER-STEPHEN", "WEDDELL", "WELLA",
    "WENNALIFE", "WENSILON", "WESTERN DIGITAL", "WESTMORE BEAUTY", "WHIP-IT",
    "WHIRLPOOL", "WHIRLPOOL COMMERCIAL", "WHIRLPOOL CORPORATION", "WHISKAS",
    "WHOLE FOODS MARKET", "WHOOP", "WICKEDLY PRIME", "WILLHI",
    "WIZARDS OF THE COAST", "WOD TAPE", "WOLFBOX", "WONDER BOUND", "WUSTHOF",
    "WYZE", "XBOX", "YAKIMA", "YAMAHA", "YATOINTO", "YES4ALL", "YESWELDER",
    "YETI", "YOOPAI", "YOUNG LIVING", "YOUTH TO THE PEOPLE", "YU-GI-OH",
    "ZESTY PAWS", "ZETTUM", "ZIPPO", "ZOETIS", "ZWILLING"
}


def main():
    normalized_block_set = {strip_accents_upper(b) for b in FULL_PERMANENT_BLOCKS}
    brands_by_name: Dict[str, Dict[str, Any]] = {}
    bci_vendor_numbers: Set[str] = set()
    IP_FILE.parent.mkdir(parents=True, exist_ok=True)

    if IP_FILE.exists():
        raw_ip = json.loads(IP_FILE.read_text(encoding="utf-8"))
        if isinstance(raw_ip, list):
            for item in raw_ip:
                if isinstance(item, str):
                    nb = strip_accents_upper(item)
                    if nb:
                        normalized_block_set.add(nb)
        elif isinstance(raw_ip, dict):
            bci_vendor_numbers.update(
                str(v).strip() for v in raw_ip.get("bci_restricted_vendor_numbers", []) if v
            )
            for item in raw_ip.get("permanent_blocks", []):
                if isinstance(item, str):
                    nb = strip_accents_upper(item)
                    if nb:
                        normalized_block_set.add(nb)
            for item in raw_ip.get("brands", []):
                if isinstance(item, str):
                    nb = strip_accents_upper(item)
                    if nb:
                        normalized_block_set.add(nb)
                elif isinstance(item, dict) and item.get("brand"):
                    nb = strip_accents_upper(item["brand"])
                    if nb:
                        brands_by_name[nb] = {
                            "brand": nb,
                            "reason": str(item.get("reason", "IP Blocklist")),
                            "status": str(item.get("status", "PERMANENT_BLOCK")),
                        }
                        if brands_by_name[nb]["status"].upper() == "PERMANENT_BLOCK":
                            normalized_block_set.add(nb)

    for nb in sorted(normalized_block_set):
        brands_by_name.setdefault(nb, {
            "brand": nb,
            "reason": "IP Blocklist",
            "status": "PERMANENT_BLOCK",
        })

    payload = {
        "version": "2026.12.17",
        "matching_mode": "EXACT_NORMALIZED_BRAND_FIELD",
        "bci_restricted_vendor_numbers": sorted(bci_vendor_numbers),
        "permanent_blocks": sorted(normalized_block_set),
        "brands": [brands_by_name[k] for k in sorted(brands_by_name.keys())],
    }
    IP_FILE.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    conn.create_function("NORM_BRAND", 1, strip_accents_upper)
    cur = conn.cursor()

    cur.execute("CREATE TABLE IF NOT EXISTS rejected_asins (asin TEXT PRIMARY KEY, reason TEXT, rejected_at TEXT)")
    now_iso = datetime.now(timezone.utc).isoformat()

    cc_brands = [
        r[0] for r in cur.execute("SELECT DISTINCT brand FROM candidate_cache WHERE brand IS NOT NULL").fetchall()
        if is_brand_blocked(r[0], normalized_block_set)
    ]
    vd_brands = [
        r[0] for r in cur.execute("SELECT DISTINCT brand FROM verified_deals WHERE brand IS NOT NULL").fetchall()
        if is_brand_blocked(r[0], normalized_block_set)
    ]

    cc_deleted = 0
    for i in range(0, len(cc_brands), 400):
        chunk = cc_brands[i:i + 400]
        ph = ",".join(["?"] * len(chunk))
        cur.execute(f"""
            INSERT OR IGNORE INTO rejected_asins (asin, reason, rejected_at)
            SELECT UPPER(TRIM(asin)), 'PERMANENT_IP_BLOCKLIST_NORM', ?
            FROM candidate_cache WHERE brand IN ({ph})
        """, [now_iso, *chunk])
        cc_deleted += cur.execute(f"DELETE FROM candidate_cache WHERE brand IN ({ph})", chunk).rowcount

    vd_marked = 0
    for i in range(0, len(vd_brands), 400):
        chunk = vd_brands[i:i + 400]
        ph = ",".join(["?"] * len(chunk))
        cur.execute(f"""
            INSERT OR IGNORE INTO rejected_asins (asin, reason, rejected_at)
            SELECT UPPER(TRIM(asin)), 'PERMANENT_IP_BLOCKLIST_NORM', ?
            FROM verified_deals WHERE brand IN ({ph})
              AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
        """, [now_iso, *chunk])
        vd_marked += cur.execute(f"""
            UPDATE verified_deals SET status = 'BLOCKED_IP_BRAND', updated_at = ?
            WHERE brand IN ({ph})
              AND COALESCE(status, '') != 'BLOCKED_IP_BRAND'
              AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
        """, [now_iso, *chunk]).rowcount

    conn.commit()
    print(f"Synced {IP_FILE} ({len(normalized_block_set)} normalized blocks | {len(bci_vendor_numbers)} BCI vendor IDs).", flush=True)
    print(f"Purged SQLite: {cc_deleted} candidate_cache rows deleted, {vd_marked} verified_deals marked BLOCKED_IP_BRAND.\n", flush=True)

    print("=== CLEAN TOP 30 REAL MULTI-SELLER WHOLESALE BRANDS (num_sellers >= 2, ZERO ACCENT/PL LEAKS) ===", flush=True)
    rows = cur.execute("""
        SELECT
            NORM_BRAND(brand) AS b,
            COUNT(*) AS leads,
            ROUND(AVG(num_sellers), 1) AS avg_sellers,
            ROUND(SUM((monthly_sold * 1.0 / (COALESCE(competitive_fba, 1) + 1)) * (COALESCE(NULLIF(avg90_bb,0), current_bb, 0) * 0.25)), 0) AS est_pool
        FROM candidate_cache
        WHERE brand IS NOT NULL AND TRIM(brand) != ''
          AND (matched_vendor IS NULL OR matched_vendor = '' OR matched_vendor LIKE '%Unmapped%')
          AND monthly_sold >= 10
          AND COALESCE(num_sellers, 0) >= 2
          AND COALESCE(NULLIF(avg90_bb,0), current_bb, 0) >= 12.0
        GROUP BY 1
        ORDER BY leads DESC
        LIMIT 30
    """).fetchall()

    for i, (b, cnt, sellers, pool) in enumerate(rows, 1):
        print(f"{i:2}. {b:<28} | Leads: {cnt:4} | Avg Sellers: {sellers:4} | Est. Pool: ${pool:,.0f}/mo", flush=True)
    conn.close()


if __name__ == "__main__":
    main()
