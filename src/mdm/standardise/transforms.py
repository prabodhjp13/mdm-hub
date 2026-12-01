"""Registered standardisation transforms. Each is f(value: str|None, arg) -> str|None.

An invalid value becomes None (NULL); the pipeline sets a DQ flag when a populated value is
nulled. NULL never matches NULL, and no surrogate values are ever produced.
"""
from __future__ import annotations

import hashlib
import os
import re
from datetime import date, datetime
from functools import lru_cache

from mdm.core import paths
from mdm.core.registry import register_transform

# ---- basic cleansing --------------------------------------------------------------


@register_transform("trim")
def trim(v, arg=None):
    v = v.strip() if v is not None else None
    return v or None


@register_transform("upper")
def upper(v, arg=None):
    return v.upper() if v is not None else None


@register_transform("lower")
def lower(v, arg=None):
    return v.lower() if v is not None else None


@register_transform("strip_control_chars")
def strip_control_chars(v, arg=None):
    return re.sub(r"[\x00-\x1f\x7f]", "", v) or None if v is not None else None


@register_transform("collapse_spaces")
def collapse_spaces(v, arg=None):
    return re.sub(r"\s+", " ", v).strip() or None if v is not None else None


@register_transform("strip_separators")
def strip_separators(v, arg=None):
    """Remove spaces, hyphens, slashes and dots (e.g. driving licence numbers)."""
    return re.sub(r"[\s\-/.]", "", v) or None if v is not None else None


@register_transform("digits_only")
def digits_only(v, arg=None):
    return re.sub(r"\D", "", v) or None if v is not None else None


@register_transform("regex_validate")
def regex_validate(v, arg=None):
    return v if v is not None and re.fullmatch(arg, v) else None


# ---- checksums --------------------------------------------------------------------

_VD = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 2, 3, 4, 0, 6, 7, 8, 9, 5], [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
       [3, 4, 0, 1, 2, 8, 9, 5, 6, 7], [4, 0, 1, 2, 3, 9, 5, 6, 7, 8], [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
       [6, 5, 9, 8, 7, 1, 0, 4, 3, 2], [7, 6, 5, 9, 8, 2, 1, 0, 4, 3], [8, 7, 6, 5, 9, 3, 2, 1, 0, 4],
       [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]]
_VP = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 5, 7, 6, 2, 8, 3, 0, 9, 4], [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
       [8, 9, 1, 6, 0, 4, 3, 5, 2, 7], [9, 4, 5, 3, 1, 2, 6, 8, 7, 0], [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
       [2, 7, 9, 3, 8, 0, 6, 4, 1, 5], [7, 0, 4, 6, 9, 1, 3, 2, 5, 8]]
_VINV = [0, 4, 3, 2, 1, 5, 6, 7, 8, 9]


def verhoeff_valid(num: str) -> bool:
    c = 0
    for i, ch in enumerate(reversed(num)):
        c = _VD[c][_VP[i % 8][int(ch)]]
    return c == 0


def verhoeff_digit(num: str) -> str:
    c = 0
    for i, ch in enumerate(reversed(num)):
        c = _VD[c][_VP[(i + 1) % 8][int(ch)]]
    return str(_VINV[c])


def luhn_digit(num: str) -> str:
    total = 0
    for i, ch in enumerate(reversed(num)):
        d = int(ch)
        if i % 2 == 0:
            d *= 2
            d = d - 9 if d > 9 else d
        total += d
    return str((10 - total % 10) % 10)


def luhn_valid(num: str) -> bool:
    return luhn_digit(num[:-1]) == num[-1]


_GST = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def gstin_check_char(first14: str) -> str:
    total = 0
    for i, ch in enumerate(first14):
        p = _GST.index(ch) * (1 if i % 2 == 0 else 2)
        total += p // 36 + p % 36
    return _GST[(36 - total % 36) % 36]


def gstin_valid(v: str) -> bool:
    return len(v) == 15 and all(c in _GST for c in v) and gstin_check_char(v[:14]) == v[14]


@register_transform("checksum_validate")
def checksum_validate(v, arg="verhoeff"):
    if v is None:
        return None
    ok = {"verhoeff": lambda: v.isdigit() and verhoeff_valid(v),
          "luhn": lambda: v.isdigit() and luhn_valid(v),
          "gstin": lambda: gstin_valid(v)}[arg]()
    return v if ok else None


# ---- names ------------------------------------------------------------------------

_SALUT = {"MR", "MRS", "MS", "MISS", "SHRI", "SHREE", "SRI", "SMT", "SMT.", "DR", "PROF", "MESSRS", "MASTER"}
_REL = re.compile(r"\b(S/O|D/O|W/O|C/O|SON OF|DAUGHTER OF|WIFE OF)\b.*$")


@register_transform("name_normalise")
def name_normalise(v, arg=None):
    if v is None:
        return None
    s = v.upper()
    s = re.sub(r"\bM/S\b\.?", " ", s)
    s = _REL.sub(" ", s)
    s = re.sub(r"[^A-Z0-9& ]", " ", s)
    toks = [t for t in s.split() if t not in _SALUT]
    return " ".join(toks) or None


# ---- phone / email / date -----------------------------------------------------------


@register_transform("phone_normalise")
def phone_normalise(v, arg=None):
    if v is None:
        return None
    d = re.sub(r"\D", "", v)
    if len(d) > 10 and d.startswith("91"):
        d = d[2:]
    d = d.lstrip("0") if len(d) > 10 else d
    d = d[-10:]
    if not re.fullmatch(r"[6-9]\d{9}", d) or len(set(d)) == 1 or d in ("9876543210", "1234567890"):
        return None
    return d


_JUNK_DOMAINS = {"test.com", "example.com", "na.com", "noemail.com", "none.com", "abc.com", "xyz.com",
                 "nomail.com", "email.com", "mail.com"}
_JUNK_LOCAL = {"na", "none", "noemail", "no", "nil", "test", "abc", "xyz", "null"}


@register_transform("email_normalise")
def email_normalise(v, arg=None):
    if v is None:
        return None
    s = v.strip().lower()
    if not re.fullmatch(r"[a-z0-9._%+\-]+@[a-z0-9\-]+(\.[a-z0-9\-]+)+", s):
        return None
    local, dom = s.split("@")
    return None if dom in _JUNK_DOMAINS or local in _JUNK_LOCAL else s


_DATE_FORMATS = ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d.%m.%Y", "%Y%m%d", "%d-%b-%Y", "%d %b %Y", "%d/%m/%y",
                 "%Y/%m/%d", "%m/%d/%Y")


@register_transform("date_normalise")
def date_normalise(v, arg=None):
    if v is None:
        return None
    s = v.strip()[:10] if re.match(r"\d{4}-\d{2}-\d{2}[ T]", v.strip()) else v.strip()
    for fmt in _DATE_FORMATS:
        try:
            d = datetime.strptime(s, fmt).date()
        except ValueError:
            continue
        if d.year in (1900, 1970, 1800, 9999, 1) or d > date.today() or d.year < 1900:
            return None
        return d.isoformat()
    return None


# ---- address ---------------------------------------------------------------------------

_ADDR_ABBR = {"RD": "ROAD", "ST": "STREET", "NR": "NEAR", "APT": "APARTMENT", "APTS": "APARTMENT",
              "BLDG": "BUILDING", "FLR": "FLOOR", "SOC": "SOCIETY", "OPP": "OPPOSITE", "NGR": "NAGAR",
              "HSG": "HOUSING", "COL": "COLONY", "LN": "LANE", "MKT": "MARKET", "BHAVAN": "BHAWAN"}


@register_transform("address_parse")
def address_parse(v, arg=None):
    if v is None:
        return None
    s = re.sub(r"[^A-Z0-9 ]", " ", v.upper())
    return " ".join(_ADDR_ABBR.get(t, t) for t in s.split()) or None


@register_transform("extract_pin")
def extract_pin(v, arg=None):
    if v is None:
        return None
    m = re.search(r"\b([1-9]\d{5})\b", v)
    return m.group(1) if m else None


# ---- lookups & tokens ------------------------------------------------------------------


@lru_cache(maxsize=16)
def _load_map(name: str) -> tuple[tuple[re.Pattern, str], ...]:
    path = paths.REFERENCE_DIR / name
    out = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "," in line and not line.startswith("#"):
                a, b = (x.strip().upper() for x in line.split(",", 1))
                out.append((re.compile(rf"(?<![A-Z0-9]){re.escape(a)}(?![A-Z0-9])"), b))
    return tuple(sorted(out, key=lambda x: -len(x[0].pattern)))


@register_transform("lookup_map")
def lookup_map(v, arg=None):
    """Synonym table (config/reference/<file>): city, state, legal suffixes ..."""
    if v is None:
        return None
    s = v.upper()
    for pat, rep in _load_map(arg if isinstance(arg, str) else arg["file"]):
        s = pat.sub(rep, s)
    return s


_tokenizer = None


def set_tokenizer(fn) -> None:
    """Plug in the bank's vault/HSM tokenisation service (value -> token)."""
    global _tokenizer
    _tokenizer = fn


@register_transform("hash_token")
def hash_token(v, arg=None):
    if v is None:
        return None
    if _tokenizer:
        return _tokenizer(v)
    salt = os.environ.get("MDM_TOKEN_SALT", "dev-only-salt")
    return "T" + hashlib.sha256((salt + v).encode()).hexdigest()[:24]


# ---- derived keys (phonetic / token sort) --------------------------------------------------

_SOUNDEX_MAP = {c: d for d, cs in {"1": "BFPV", "2": "CGJKQSXZ", "3": "DT", "4": "L", "5": "MN", "6": "R"}.items()
                for c in cs}


def _indian_soundex(tok: str) -> str:
    """Soundex tuned for Indian names: V/W folded, J/Z/S merged, H and vowels dropped, doubled
    letters collapsed (SHARMA/SHARMAH, VIJAY/WIJAY, MOHAMMED/MOHAMMAD)."""
    t = re.sub(r"[^A-Z]", "", tok.upper().replace("W", "V").replace("PH", "F"))
    if not t:
        return ""
    out, prev = t[0], _SOUNDEX_MAP.get(t[0], "")
    for ch in t[1:]:
        code = _SOUNDEX_MAP.get(ch, "")
        if code and code != prev:
            out += code
        if ch not in "HW":
            prev = code
    return (out + "000")[:4]


def phonetic_key(v: str | None) -> str | None:
    if not v:
        return None
    codes = sorted(c for c in (_indian_soundex(t) for t in v.split()) if c)
    return "".join(codes) or None


def token_sort_key(v: str | None) -> str | None:
    return " ".join(sorted(v.split())) if v else None
