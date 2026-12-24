#!/usr/bin/env python3
"""Pre-upload review of a POI ingestion parquet file (PRELIMINARY stage rules).

Returns only the rows that are likely to be rejected by the pipeline, or whose
values look written in the wrong column. Column names are the ones used by the
pipeline input parquet (street, compound_name_en, ...).

Usage:
    python3 check_rows.py INPUT.parquet [--out OUT.csv|OUT.parquet]
                          [--min-confidence low|medium|high] [--json-summary]

Reading parquet needs pyarrow or duckdb (either one). Nothing else is required.
"""
import argparse
import csv
import json
import math
import os
import re
import sys
import unicodedata
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
AREAS_FILE = os.path.join(HERE, "..", "references", "service_areas.json")

# --------------------------------------------------------------------------
# Tunable rule constants (see references/rules.md)
# --------------------------------------------------------------------------
TEXT_FIELDS = ["name_id", "name_en", "outlet_name_id", "outlet_name_en",
               "compound_name_id", "compound_name_en", "address", "street"]
# the pipeline names the street failures "street_name_*"
REASON_PREFIX = {"street": "street_name"}
REQUIRED_COLUMNS = TEXT_FIELDS + [
    "block", "house_number", "neighbourhood", "hamlet", "sub_district", "district",
    "city", "province", "postal_code", "latitude", "longitude", "goto_service_area_name",
    "country_code", "status", "tags", "geometry", "parent_place_id"]

MIN_COMPOUND_LEN = 3          # "Q2" is rejected
MAX_HOUSE_NUMBER_LEN = 8      # counted after stripping the no/nomor/# prefix
HN_PREFIX_RE = re.compile(r"^\s*(?:(?:nomor|no(?![a-z]))\s*[.:]?|#)\s*", re.I)
MIN_COORD_DECIMALS = 5        # 4 decimals fail; example data has >= 7
ALLOWED_STATUS = {"ACTIVE", "INACTIVE"}
MAX_RT_RW_DIGITS = 3          # RW005 passes, RW.0012 fails

# Characters / scripts seen in rejected rows (evidence based).
BAD_CHARS = re.compile(r"[|<>{}\[\]_:?*#《》【】]")
CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")

# Profanity, mostly Indonesian (incl. Javanese / Sundanese / Betawi / Batak slang) plus common English.
# STRONG terms are unambiguous and also match inside longer words/affixed forms (e.g. "ngentotin").
PROFANITY_STRONG = {
    "kontol", "memek", "brengsek", "ngentot", "entot", "kentot", "kentu", "jembut", "jancok", "jancuk", "dancok",
    "diancuk", "bangsat", "bajingan", "keparat", "bedebah", "pelacur", "pukimak", "cibai", "bokep",
    "colmek", "ngewe", "ngaceng", "ngecrot", "sundal", "lonte", "kampret", "goblok", "tolol",
    "motherfucker", "fuck", "bitch", "asshole", "pussy", "whore",
}
# AMBIGUOUS terms only match as whole words (they appear inside legitimate words/names otherwise).
PROFANITY_WORDS = {
    # sexual / body
    "pepek", "puki", "perek", "peler", "kimak", "kanjut", "titit", "itil", "toket", "tetek", "pantat",
    "sange", "bispak", "cabo", "pecun", "jablay", "murahan", "mesum", "bugil", "sepong", "coli",
    "bencong", "banci", "kampang", "bejat", "cuki", "cukimai",
    # insults / swearing
    "asu", "anjing", "anjir", "anjrit", "bgst", "bacot", "kunyuk", "sinting", "bodat", "pekok",
    "tai", "taik", "berak", "laknat", "kurang ajar", "jelek", "sarap", "budug", "eek", "kimak",
    # English
    "shit", "dick", "cunt", "slut", "bastard", "cock", "porn",
}
# NOT included on purpose (legitimate POI names): babi (Babi Guling), monyet (Hutan Monyet), setan, homo, sex.
_strong = "|".join(sorted(PROFANITY_STRONG, key=len, reverse=True))
_words = "|".join(re.escape(w) for w in sorted(PROFANITY_WORDS, key=len, reverse=True))
PROFANITY_STRONG_RE = re.compile(r"(" + _strong + r")")
PROFANITY_RE = re.compile(r"(?<![a-z])(" + _words + r")(?![a-z])")


def find_profanity(text):
    """Return the matched profane term or None. Checks the raw and the repeat-collapsed text."""
    low = unicodedata.normalize("NFKD", text.lower())
    for cand in (low, re.sub(r"(.)\1{2,}", r"\1", low), re.sub(r"(.)\1+", r"\1", low)):
        m = PROFANITY_STRONG_RE.search(cand) or PROFANITY_RE.search(cand)
        if m:
            return m.group(1)
    return None

STREET_ID_RE = re.compile(r"^(jl|jln|jalan|gg|gang)(?![a-z])", re.I)
STREET_GENERIC_TOKENS = {"jl", "jln", "jalan", "gg", "gang", "raya"}
RW_RE = re.compile(r"^RW\s?\.?\s?\d{1,%d}$" % MAX_RT_RW_DIGITS, re.I)
RT_RE = re.compile(r"^RT\s?\.?\s?\d{1,%d}$" % MAX_RT_RW_DIGITS, re.I)
CONF_RANK = {"low": 0, "medium": 1, "high": 2}

PROVINCES = [
    "Aceh", "Sumatera Utara", "Sumatera Barat", "Riau", "Kepulauan Riau", "Jambi",
    "Sumatera Selatan", "Bengkulu", "Lampung", "Kepulauan Bangka Belitung", "DKI Jakarta",
    "Jawa Barat", "Banten", "Jawa Tengah", "DI Yogyakarta", "Jawa Timur", "Bali",
    "Nusa Tenggara Barat", "Nusa Tenggara Timur", "Kalimantan Barat", "Kalimantan Tengah",
    "Kalimantan Selatan", "Kalimantan Timur", "Kalimantan Utara", "Sulawesi Utara",
    "Sulawesi Tengah", "Sulawesi Selatan", "Sulawesi Tenggara", "Sulawesi Barat",
    "Gorontalo", "Maluku", "Maluku Utara", "Papua", "Papua Barat", "Papua Selatan",
    "Papua Tengah", "Papua Pegunungan", "Papua Barat Daya"]


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def s(v):
    """Stripped string; '' for null-like values."""
    if v is None:
        return ""
    if isinstance(v, float) and math.isnan(v):
        return ""
    t = str(v).strip()
    return "" if t in ("\\N", "nan", "NaN", "None", "<NA>") else t


def norm_key(t):
    t = unicodedata.normalize("NFKD", t.lower())
    t = "".join(ch for ch in t if not unicodedata.combining(ch))
    return re.sub(r"[^a-z]", "", t)


def norm_province(t):
    k = norm_key(t)
    k = k.replace("provinsi", "")
    aliases = {"daerahkhususibukotajakarta": "dkijakarta", "jakarta": "dkijakarta",
               "daerahistimewayogyakarta": "diyogyakarta", "yogyakarta": "diyogyakarta",
               "bangkabelitung": "kepulauanbangkabelitung", "ntb": "nusatenggarabarat",
               "ntt": "nusatenggaratimur", "nanggroeaceh": "aceh"}
    return aliases.get(k, k)


KNOWN_PROVINCES = {norm_province(p) for p in PROVINCES}


def norm_city(t):
    k = norm_key(t)
    return k


def tag_set(v):
    if v is None:
        return set()
    if isinstance(v, (list, tuple, set)) or hasattr(v, "tolist"):
        items = v.tolist() if hasattr(v, "tolist") else v
        return {s(i).lower() for i in items if s(i)}
    return {p.strip().lower() for p in re.split(r'[\[\]",]+', str(v)) if p.strip()} - {"\\n"}


def decimals(x):
    try:
        f = float(x)
    except (TypeError, ValueError):
        return None
    r = repr(f)
    if "e" in r:
        return 99
    return len(r.split(".")[1]) if "." in r and r.split(".")[1] != "0" else 0


def has_invalid_chars(t):
    if CONTROL.search(t) or BAD_CHARS.search(t):
        return True
    for ch in t:
        cat = unicodedata.category(ch)
        if cat.startswith("L") and ord(ch) > 0x024F:  # non-Latin script (Arabic, CJK, ...)
            return True
        if cat in ("So", "Sk") and ord(ch) > 0x2000:  # emoji / symbols
            return True
    return False


def load_areas():
    try:
        with open(AREAS_FILE, encoding="utf-8") as fh:
            areas = json.load(fh)["areas"]
    except (OSError, ValueError):
        return {}, {}
    prov = {a: {norm_province(p) for p in v["provinces"]} for a, v in areas.items()}
    cities = {a: {norm_city(c) for c in v["cities"]} for a, v in areas.items()}
    return prov, cities


AREA_PROVINCES, AREA_CITIES = load_areas()
AREA_KEYS = {norm_key(a): a for a in AREA_PROVINCES}
STRICT_CITY_HOME = {}  # "Kota X" whose name equals a service area (or Jakarta -> JABODETABEK)
for _a in AREA_PROVINCES:
    STRICT_CITY_HOME[norm_city("Kota " + _a)] = _a
for _j in ("Selatan", "Barat", "Timur", "Pusat", "Utara"):
    STRICT_CITY_HOME[norm_city("Kota Jakarta " + _j)] = "JABODETABEK"


class F:
    """One finding."""
    __slots__ = ("reason", "columns", "confidence", "detail")

    def __init__(self, reason, columns, confidence="high", detail=""):
        self.reason, self.columns, self.confidence, self.detail = reason, columns, confidence, detail


def rp(field):
    return REASON_PREFIX.get(field, field)


# --------------------------------------------------------------------------
# Rejection rules (PRELIMINARY stage)
# --------------------------------------------------------------------------
def rules_missing(r, out):
    for col in ("address", "city", "district", "sub_district", "province"):
        if not s(r.get(col)):
            out.append(F(f"{col}_missing_value_error", [col], "high", "empty"))
    for col in ("latitude", "longitude"):
        if not s(r.get(col)):
            out.append(F(f"{col}_missing_value_error", [col], "high", "empty"))
    if not s(r.get("name_id")) and not s(r.get("name_en")):
        out.append(F("name_both_languages_empty_error", ["name_id", "name_en"], "high", "both empty"))
    elif not s(r.get("name_id")):
        out.append(F("name_id_missing_value_error", ["name_id"], "high", "empty"))


def rules_text(r, out):
    for col in TEXT_FIELDS:
        v = s(r.get(col))
        if not v:
            continue
        if has_invalid_chars(v):
            out.append(F(f"{rp(col)}_invalid_chars_error", [col], "high", repr(v[:60])))
        bad = find_profanity(v)
        if bad:
            out.append(F(f"{rp(col)}_profanity_error", [col], "high", f"'{bad}'"))
    for col in ("compound_name_id", "compound_name_en"):
        v = s(r.get(col))
        if v and len(v) < MIN_COMPOUND_LEN:
            out.append(F(f"{col}_too_short_error", [col], "high", repr(v)))
    street = s(r.get("street"))
    if street:
        toks = [t for t in re.split(r"[^a-z0-9]+", street.lower()) if t]
        if toks and all(t in STREET_GENERIC_TOKENS for t in toks):
            out.append(F("street_name_invalid_chars_error", ["street"], "medium",
                         f"{street!r} has no actual street name (only Jl/Jalan/Gg/Raya)"))
        elif not STREET_ID_RE.match(street):
            out.append(F("street_name_missing_identifiers_error", ["street"], "high",
                         f"{street!r} does not start with Jl./Jalan/Gg./Gang"))


# Expected house-number ranges, e.g. "No. 23-24", "17-18", "1-5", "12A-12B": exempt from the length rule.
HN_RANGE_RE = re.compile(r"^(?:no(?:mor)?\.?\s*)?\d+[A-Za-z]?\s*-\s*\d+[A-Za-z]?$", re.I)


def rules_format(r, out):
    hn = s(r.get("house_number"))
    bare = HN_PREFIX_RE.sub("", hn)
    if len(bare) > MAX_HOUSE_NUMBER_LEN and not HN_RANGE_RE.match(hn):
        out.append(F("house_number_too_long_error", ["house_number"], "high", f"{hn!r} ({len(bare)} chars without prefix)"))
    ham = s(r.get("hamlet"))
    if ham and not RW_RE.match(ham):
        long_ = len(ham) > 7 or re.search(r"^RW\s?\.?\s?0\d{3,}$", ham, re.I)
        out.append(F("hamlet_too_long_error" if long_ else "hamlet_invalid_rw_number_error",
                     ["hamlet"], "high", f"{ham!r} is not RW + 1-{MAX_RT_RW_DIGITS} digits"))
    nb = s(r.get("neighbourhood"))
    if nb and not RT_RE.match(nb):
        long_ = len(nb) > 7 or re.search(r"^RT\s?\.?\s?\d{4}$", nb, re.I)
        out.append(F("neighbourhood_too_long_error" if long_ else "neighbourhood_invalid_rt_number_error",
                     ["neighbourhood"], "high", f"{nb!r} is not RT + 1-{MAX_RT_RW_DIGITS} digits"))
    pc = s(r.get("postal_code"))
    if pc:
        want = 6 if s(r.get("country_code")).upper() == "SG" else 5
        if not re.fullmatch(r"\d{%d}" % want, pc):
            out.append(F("postal_code_invalid_format_error", ["postal_code"], "high", f"{pc!r} (need {want} digits)"))
    for col, reason in (("latitude", "latitude_low_precision_error"), ("longitude", "longitude_low_precision_error")):
        d = decimals(r.get(col)) if s(r.get(col)) else None
        if d is not None and d < MIN_COORD_DECIMALS:
            out.append(F(reason, [col], "high", f"{r.get(col)} has {d} decimals (< {MIN_COORD_DECIMALS})"))
    status = s(r.get("status")).upper()
    if status not in ALLOWED_STATUS:
        out.append(F("status_invalid_value_error", ["status"], "high" if status else "medium",
                     f"{s(r.get('status'))!r} not in {sorted(ALLOWED_STATUS)}"))


def rules_conditional(r, out):
    tags = tag_set(r.get("tags"))
    if "address" in tags and not s(r.get("house_number")):
        out.append(F("house_number_required_for_point_address", ["house_number"], "high", "tag 'address' but house_number empty"))
    if "gate" in tags and not s(r.get("parent_place_id")):
        out.append(F("parent_place_id_not_found", ["parent_place_id"], "high", "tag 'gate' but parent_place_id empty"))
    if "aoi" in tags and not s(r.get("geometry")):
        out.append(F("aoi_missing_geometry", ["geometry"], "high", "tag 'aoi' but geometry empty"))
    if not s(r.get("street")) and not s(r.get("compound_name_id")) and not s(r.get("compound_name_en")):
        out.append(F("street_name_required_when_no_compound", ["street"], "high", "street and compound names all empty"))


def rules_city_boundary(r, out):
    """not_in_city_boundary: city must be inside goto_service_area_name. Conservative."""
    area_raw = s(r.get("goto_service_area_name"))
    city = s(r.get("city"))
    if not area_raw:
        out.append(F("not_in_city_boundary", ["goto_service_area_name"], "medium", "goto_service_area_name is empty"))
        return
    area = AREA_KEYS.get(norm_key(area_raw))
    if area is None or not city:
        return  # unknown area or missing city (reported elsewhere): cannot judge
    ck = norm_city(city)
    if ck in AREA_CITIES[area]:
        return
    prov = norm_province(s(r.get("province")))
    if prov in KNOWN_PROVINCES and prov not in AREA_PROVINCES[area]:
        out.append(F("not_in_city_boundary", ["goto_service_area_name", "city", "province"], "high",
                     f"service area {area_raw} vs city {city} / province {s(r.get('province'))}"))
        return
    home = STRICT_CITY_HOME.get(ck)
    if home and home != area:
        out.append(F("not_in_city_boundary", ["goto_service_area_name", "city"], "high",
                     f"city {city} belongs to service area {home}, not {area_raw}"))


# --------------------------------------------------------------------------
# Misplaced-value detection (value written in the wrong column)
# --------------------------------------------------------------------------
BLOCK_RE = re.compile(r"\b(blok|blk|bl)\.?\s*[a-z]{0,2}\d*[a-z]?\b", re.I)
NO_RE = re.compile(r"\b(no|nomor)\.?\s*\d+", re.I)
RTRW_RE = re.compile(r"\b(rt|rw)\s?\.?\s?\d+", re.I)
ADMIN_RE = re.compile(r"\b(kel|kelurahan|kec|kecamatan|desa|dusun)\b\.?", re.I)
POSTAL_RE = re.compile(r"(?<!\d)\d{5}(?!\d)")
PHONE_RE = re.compile(r"(\+?62|\b0)8\d{8,11}|\b\d{3,4}[- ]\d{3,4}[- ]\d{3,5}\b")
STREET_PREFIX_RE = re.compile(r"^(jl|jln|jalan|gg|gang)\b", re.I)
ADMIN_ABBR_RE = re.compile(r"\b(kel|kec)\.|\b(kelurahan|kecamatan)\b\s*[:,]", re.I)


def misplaced(r, out):
    def add(col, target, why, conf="medium"):
        out.append(F("suspected_misplaced_value", [col], conf, f"{col} -> {target}: {why}"))

    street = s(r.get("street"))
    if street:
        if BLOCK_RE.search(street) and not STREET_PREFIX_RE.match(street):
            add("street", "block", f"{street!r} looks like a block")
        elif BLOCK_RE.search(street):
            add("street", "block", f"{street!r} contains a block part", "low")
        if NO_RE.search(street):
            add("street", "house_number", f"{street!r} contains a house number")
        if RTRW_RE.search(street):
            add("street", "neighbourhood/hamlet", f"{street!r} contains RT/RW")
        if ADMIN_ABBR_RE.search(street):
            add("street", "sub_district/district", f"{street!r} contains Kel./Kec.")
        if POSTAL_RE.search(street):
            add("street", "postal_code", f"{street!r} contains a 5-digit postal code")
        for col in ("city", "province", "district", "sub_district"):
            v = s(r.get(col))
            if v and norm_key(v) and norm_key(v) == norm_key(street):
                add("street", col, f"{street!r} equals {col}")

    hn = s(r.get("house_number"))
    if hn:
        if BLOCK_RE.search(hn):
            add("house_number", "block", f"{hn!r} contains a block part")
        if STREET_PREFIX_RE.match(hn) or re.search(r"\b(jl|jalan|gg|gang)\b", hn, re.I):
            add("house_number", "street", f"{hn!r} looks like a street")
        if RTRW_RE.search(hn):
            add("house_number", "neighbourhood/hamlet", f"{hn!r} contains RT/RW")
        if not re.search(r"\d", hn) and not STREET_PREFIX_RE.match(hn):
            add("house_number", "street/block", f"{hn!r} has no digit", "low")
        elif re.fullmatch(r"\d{5}", hn):
            add("house_number", "postal_code", f"{hn!r} looks like a postal code", "low")

    blk = s(r.get("block"))
    if blk:
        if NO_RE.search(blk) and not BLOCK_RE.search(blk):
            add("block", "house_number", f"{blk!r} looks like a house number")
        elif re.fullmatch(r"\d+", blk):
            add("block", "house_number", f"{blk!r} is a bare number", "low")
        if STREET_PREFIX_RE.match(blk):
            add("block", "street", f"{blk!r} looks like a street")

    for col in ("compound_name_id", "compound_name_en"):
        v = s(r.get(col))
        if v and (RTRW_RE.search(v) or ADMIN_ABBR_RE.search(v) or "\n" in v or (NO_RE.search(v) and BLOCK_RE.search(v))):
            add(col, "address", f"{v[:50]!r} looks like a full address")
        elif v and STREET_PREFIX_RE.match(v):
            add(col, "street", f"{v[:50]!r} starts with a street prefix", "low")

    # Names: a bare "Kantor Kelurahan X" is a legitimate POI name, so an address-like name needs
    # several address signals at once. Identical values in several name columns are reported once.
    # Address-tagged rows: name_id/name_en are expected to look like an address (no admin boundary),
    # so the address-like name checks are skipped for them. Phone numbers are still flagged.
    is_address_row = "address" in tag_set(r.get("tags"))
    by_value = {}
    for col in ("name_id", "name_en", "outlet_name_id", "outlet_name_en"):
        v = s(r.get(col))
        if v:
            by_value.setdefault(v, []).append(col)
    for v, cols_ in by_value.items():
        label = "/".join(cols_)
        if PHONE_RE.search(v):
            out.append(F("suspected_misplaced_value", cols_, "medium", f"{label} -> (remove phone number): {v[:50]!r}"))
        signals = sum(bool(x) for x in (RTRW_RE.search(v), ADMIN_ABBR_RE.search(v), NO_RE.search(v),
                                         POSTAL_RE.search(v), v.count(",") >= 2, STREET_PREFIX_RE.match(v)))
        if is_address_row:
            continue
        if signals >= 2:
            out.append(F("suspected_misplaced_value", cols_, "medium", f"{label} -> address: {v[:50]!r} looks like an address"))
        elif STREET_PREFIX_RE.match(v):
            out.append(F("suspected_misplaced_value", cols_, "low", f"{label} -> street/address: {v[:50]!r} starts with a street prefix"))

    ham, nb = s(r.get("hamlet")), s(r.get("neighbourhood"))
    if ham and re.match(r"^RT(?![A-Za-z])", ham, re.I):
        add("hamlet", "neighbourhood", f"{ham!r} is an RT value")
    elif ham and not re.match(r"^RW", ham, re.I) and not re.search(r"\d", ham):
        add("hamlet", "sub_district", f"{ham!r} is a place name, not an RW number", "low")
    if nb and re.match(r"^RW(?![A-Za-z])", nb, re.I):
        add("neighbourhood", "hamlet", f"{nb!r} is an RW value")
    elif nb and not re.match(r"^RT", nb, re.I) and not re.search(r"\d", nb):
        add("neighbourhood", "sub_district", f"{nb!r} is a place name, not an RT number", "low")

    sub, dist, city, prov = (s(r.get(c)) for c in ("sub_district", "district", "city", "province"))
    if sub and re.search(r"\b(kec|kecamatan)\b", sub, re.I):
        add("sub_district", "district", f"{sub!r} has a Kec. prefix")
    if dist and re.search(r"\b(kel|kelurahan|desa)\b", dist, re.I):
        add("district", "sub_district", f"{dist!r} has a Kel./Desa prefix")
    if city and norm_province(city) in KNOWN_PROVINCES and norm_province(city) != norm_province(prov):
        add("city", "province", f"{city!r} is a province name")
    if prov and re.match(r"^(kota|kab|kabupaten)\b", prov, re.I):
        add("province", "city", f"{prov!r} looks like a city/regency")
    elif prov and norm_province(prov) not in KNOWN_PROVINCES and s(r.get("country_code")).upper() == "ID":
        add("province", "province/city", f"{prov!r} is not a recognised Indonesian province", "low")

    lat, lon = s(r.get("latitude")), s(r.get("longitude"))  # blank/NaN -> '', skipped below
    try:
        la, lo = float(lat), float(lon)
    except (TypeError, ValueError):
        la = lo = None
    if la is not None and s(r.get("country_code")).upper() in ("ID", ""):
        if (94 <= la <= 142) and (-12 <= lo <= 8):
            add("latitude", "longitude", f"lat={la} lon={lo} look swapped", "high")
        elif not (-12 <= la <= 8 and 94 <= lo <= 142):
            add("latitude", "latitude/longitude", f"({la}, {lo}) outside Indonesia", "medium")


RULES = [rules_missing, rules_text, rules_format, rules_conditional, rules_city_boundary, misplaced]


def check_row(row):
    out = []
    for rule in RULES:
        rule(row, out)
    return out


# --------------------------------------------------------------------------
# I/O
# --------------------------------------------------------------------------
def read_parquet(path):
    try:
        import pyarrow.parquet as pq
        t = pq.read_table(path)
        return t.column_names, t.to_pylist()
    except ImportError:
        pass
    try:
        import duckdb
    except ImportError:
        sys.exit("Need pyarrow or duckdb to read parquet (pip install pyarrow).")
    cur = duckdb.connect().execute("select * from read_parquet(?)", [path])
    cols = [d[0] for d in cur.description]
    return cols, [dict(zip(cols, row)) for row in cur.fetchall()]


def write_out(path, cols, rows):
    if path.lower().endswith(".parquet"):
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
            pq.write_table(pa.Table.from_pylist(rows, schema=None), path)
            return
        except ImportError:
            sys.exit("Writing parquet needs pyarrow; use a .csv output instead.")
    with open(path, "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if v is None else v) for k, v in r.items()})


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("input")
    ap.add_argument("--out", help="output path (.csv or .parquet); default <input>_flagged.csv")
    ap.add_argument("--min-confidence", choices=["low", "medium", "high"], default="low")
    ap.add_argument("--json-summary", action="store_true", help="print the summary as JSON")
    a = ap.parse_args()

    cols, rows = read_parquet(a.input)
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in cols]
    if missing_cols:
        print("WARNING: input lacks expected columns (rules on them are skipped): " + ", ".join(missing_cols),
              file=sys.stderr)
    floor = CONF_RANK[a.min_confidence]

    flagged, reason_counts, col_counts = [], Counter(), Counter()
    for i, row in enumerate(rows, start=1):
        found = [f for f in check_row(row) if CONF_RANK[f.confidence] >= floor]
        if not found:
            continue
        for f in found:
            reason_counts[(f.reason, f.confidence)] += 1
            for c in f.columns:
                col_counts[c] += 1
        best = max((f.confidence for f in found), key=CONF_RANK.get)
        rec = {"input_row_number": i}
        rec.update(row)
        rec["review_reasons"] = "; ".join(dict.fromkeys(f.reason for f in found))
        rec["review_columns"] = "; ".join(dict.fromkeys(c for f in found for c in f.columns))
        rec["review_confidence"] = best
        rec["review_details"] = " | ".join(f"[{f.confidence}] {f.reason}: {f.detail}" for f in found)
        flagged.append(rec)

    out_path = a.out or os.path.splitext(a.input)[0] + "_flagged.csv"
    out_cols = ["input_row_number"] + cols + ["review_reasons", "review_columns", "review_confidence", "review_details"]
    write_out(out_path, out_cols, flagged)

    summary = {
        "input_rows": len(rows), "flagged_rows": len(flagged), "output": out_path,
        "by_reason": [{"reason": k[0], "confidence": k[1], "rows": v} for k, v in sorted(reason_counts.items())],
        "not_checked": ["parent_place_id existence in the reference table (only 'gate' without a parent is checked)"],
    }
    if a.json_summary:
        print(json.dumps(summary, indent=1))
    else:
        print(f"Input rows: {len(rows)} | flagged rows: {len(flagged)} | output: {out_path}")
        for k, v in sorted(reason_counts.items(), key=lambda kv: (-kv[1], kv[0])):
            print(f"  {v:5d}  {k[0]}  ({k[1]})")
        print("Not checked offline: " + summary["not_checked"][0])


if __name__ == "__main__":
    main()
