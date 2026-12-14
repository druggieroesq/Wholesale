#!/usr/bin/env python3
"""
tools/sync_normalized_ip_blocklist.py (v20.69)
----------------------------------------------
1. Normalizes all brands via NFD accent-stripping (matching Code.gs stripAccentsUpper)
   so variants like LANCÔME -> LANCOME are caught deterministically.
2. Syncs /app/data/ip_blocklist.json with the full 2026.12.13 PERMANENT_BLOCK set.
3. Logs matching ASINs into rejected_asins, marks verified_deals as BLOCKED_IP_BRAND,
   and deletes blocked rows from candidate_cache.
4. Patches /app/tools/push_full_backlog_to_sheet.py to use _norm_brand() + num_sellers >= 2.
5. Prints the Top 30 IP-clean, multi-seller wholesale brands (num_sellers >= 2).
"""

import json
import re
import sqlite3
import unicodedata
from pathlib import Path


def strip_accents_upper(s: str) -> str:
    if not s:
        return ""
    s = unicodedata.normalize("NFD", str(s))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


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
    ip_file = Path("/app/data/ip_blocklist.json")
    ip_file.parent.mkdir(parents=True, exist_ok=True)

    if ip_file.exists():
        raw_ip = json.loads(ip_file.read_text())
        if isinstance(raw_ip, list):
            for item in raw_ip:
                if isinstance(item, str):
                    normalized_block_set.add(strip_accents_upper(item))
            ip_file.write_text(json.dumps(sorted(normalized_block_set), indent=2) + "\n")
        elif isinstance(raw_ip, dict):
            for item in raw_ip.get("permanent_blocks", []):
                normalized_block_set.add(strip_accents_upper(item))
            for item in raw_ip.get("brands", []):
                if isinstance(item, dict) and item.get("status") == "PERMANENT_BLOCK":
                    normalized_block_set.add(strip_accents_upper(item["brand"]))
            ip_file.write_text(json.dumps({
                "version": "2026.12.13",
                "matching_mode": "EXACT_NORMALIZED_BRAND_FIELD",
                "permanent_blocks": sorted(normalized_block_set)
            }, indent=2) + "\n")
    else:
        ip_file.write_text(json.dumps(sorted(normalized_block_set), indent=2) + "\n")

    conn = sqlite3.connect("/app/data/hunter_engine.db", timeout=30)
    conn.create_function("NORM_BRAND", 1, strip_accents_upper)
    cur = conn.cursor()

    cur.execute("CREATE TABLE IF NOT EXISTS rejected_asins (asin TEXT PRIMARY KEY, reason TEXT, rejected_at TEXT)")

    cc_brands = [
        r[0] for r in cur.execute("SELECT DISTINCT brand FROM candidate_cache WHERE brand IS NOT NULL").fetchall()
        if strip_accents_upper(r[0]) in normalized_block_set
    ]
    vd_brands = [
        r[0] for r in cur.execute("SELECT DISTINCT brand FROM verified_deals WHERE brand IS NOT NULL").fetchall()
        if strip_accents_upper(r[0]) in normalized_block_set
    ]

    cc_deleted = 0
    for i in range(0, len(cc_brands), 400):
        chunk = cc_brands[i:i + 400]
        ph = ",".join(["?"] * len(chunk))
        cur.execute(f"""
            INSERT OR IGNORE INTO rejected_asins (asin, reason, rejected_at)
            SELECT UPPER(TRIM(asin)), 'PERMANENT_IP_BLOCKLIST_NORM', datetime('now')
            FROM candidate_cache WHERE brand IN ({ph})
        """, chunk)
        cc_deleted += cur.execute(f"DELETE FROM candidate_cache WHERE brand IN ({ph})", chunk).rowcount

    vd_marked = 0
    for i in range(0, len(vd_brands), 400):
        chunk = vd_brands[i:i + 400]
        ph = ",".join(["?"] * len(chunk))
        cur.execute(f"""
            INSERT OR IGNORE INTO rejected_asins (asin, reason, rejected_at)
            SELECT UPPER(TRIM(asin)), 'PERMANENT_IP_BLOCKLIST_NORM', datetime('now')
            FROM verified_deals WHERE brand IN ({ph})
        """, chunk)
        vd_marked += cur.execute(f"""
            UPDATE verified_deals SET status = 'BLOCKED_IP_BRAND'
            WHERE brand IN ({ph}) AND COALESCE(status,'') != 'BLOCKED_IP_BRAND'
        """, chunk).rowcount

    conn.commit()
    print(f"Synced {ip_file} ({len(normalized_block_set)} normalized blocks).", flush=True)
    print(f"Purged SQLite: {cc_deleted} candidate_cache rows deleted, {vd_marked} verified_deals marked BLOCKED_IP_BRAND.\n", flush=True)

    p = Path("/app/tools/push_full_backlog_to_sheet.py")
    if p.exists():
        code = p.read_text()
        norm_helper = '''import unicodedata as _ud
def _norm_brand(s: str) -> str:
    if not s:
        return ""
    s = "".join(ch for ch in _ud.normalize("NFD", str(s)) if _ud.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    return re.sub(r"\\s+", " ", re.sub(r"[^A-Z0-9&+\\s-]", " ", s)).strip()
'''
        if "def _norm_brand(" not in code:
            code = code.replace("BLOCKED_ASINS =", norm_helper + "BLOCKED_ASINS =")
        code = code.replace("brand.upper() in BLOCKED_BRANDS", "_norm_brand(brand) in BLOCKED_BRANDS")
        code = code.replace(
            'if cost_source == "MODELED_ESTIMATE" and (our_share < 0.5 or our_monthly_profit < 25.0):',
            'if cost_source == "MODELED_ESTIMATE" and (total_sellers < 2 or our_share < 0.5 or our_monthly_profit < 25.0):'
        )
        p.write_text(code)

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
