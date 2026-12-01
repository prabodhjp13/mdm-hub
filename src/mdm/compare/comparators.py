"""Comparator library. Each is f(a, b, params) -> similarity in [0,1], or None when either side is NULL.

NULL never matches NULL: every comparator returns None if a value is missing, and the
scorers treat None as "no evidence" (0 for weighted sums, a failed condition for rules).
"""
from __future__ import annotations

import math
from datetime import date
from functools import lru_cache

from rapidfuzz import fuzz
from rapidfuzz.distance import DamerauLevenshtein, JaroWinkler, Levenshtein

from mdm.core.registry import register_comparator


def _nn(a, b) -> bool:
    return a is not None and b is not None and a == a and b == b


@register_comparator("exact")
def exact(a, b, p):
    return None if not _nn(a, b) else float(a == b)


@register_comparator("exact_null_safe")
def exact_null_safe(a, b, p):
    return 0.0 if not _nn(a, b) else float(a == b)


@register_comparator("jaro_winkler")
def jaro_winkler(a, b, p):
    return None if not _nn(a, b) else JaroWinkler.similarity(a, b)


@register_comparator("levenshtein")
def levenshtein(a, b, p):
    return None if not _nn(a, b) else Levenshtein.normalized_similarity(a, b)


@register_comparator("damerau_levenshtein")
def damerau_levenshtein(a, b, p):
    return None if not _nn(a, b) else DamerauLevenshtein.normalized_similarity(a, b)


@register_comparator("token_set_ratio")
def token_set_ratio(a, b, p):
    return None if not _nn(a, b) else fuzz.token_set_ratio(a, b) / 100


@register_comparator("token_sort_ratio")
def token_sort_ratio(a, b, p):
    return None if not _nn(a, b) else fuzz.token_sort_ratio(a, b) / 100


@register_comparator("phonetic_eq")
def phonetic_eq(a, b, p):
    """Compares precomputed phonetic keys (<attr>_phon) – equal keys => 1."""
    return None if not _nn(a, b) else float(a == b)


@lru_cache(maxsize=200_000)
def _grams(s: str, q: int) -> frozenset:
    s = f" {s} "
    return frozenset(s[i:i + q] for i in range(max(len(s) - q + 1, 1)))


@register_comparator("jaccard_ngram")
def jaccard_ngram(a, b, p):
    if not _nn(a, b):
        return None
    ga, gb = _grams(a, (p or {}).get("q", 3)), _grams(b, (p or {}).get("q", 3))
    return len(ga & gb) / len(ga | gb)


@lru_cache(maxsize=200_000)
def _d(s: str) -> date | None:
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


@register_comparator("date_tolerance")
def date_tolerance(a, b, p):
    """1.0 if within ±days (default 0) – or the day/month are swapped when allow_dm_swap."""
    if not _nn(a, b):
        return None
    p = p or {}
    da, db = _d(a), _d(b)
    if da is None or db is None:
        return None
    if abs((da - db).days) <= p.get("days", 0):
        return 1.0
    if p.get("allow_dm_swap") and da.year == db.year and da.day <= 12 and db.day <= 12 \
            and da.day == db.month and da.month == db.day:
        return 1.0
    return 0.0


@register_comparator("numeric_tolerance")
def numeric_tolerance(a, b, p):
    if not _nn(a, b):
        return None
    try:
        x, y = float(a), float(b)
    except ValueError:
        return None
    tol = (p or {}).get("tolerance", 0.0)
    if (p or {}).get("relative"):
        base = max(abs(x), abs(y), 1e-12)
        return float(abs(x - y) / base <= tol)
    return float(abs(x - y) <= tol)


@register_comparator("geo_distance_km")
def geo_distance_km(a, b, p):
    """Values are 'lat,lon'. Similarity = 1 - distance/max_km (default 1 km), floored at 0."""
    if not _nn(a, b):
        return None
    try:
        la1, lo1 = map(float, a.split(","))
        la2, lo2 = map(float, b.split(","))
    except ValueError:
        return None
    r = 6371.0
    dphi, dl = math.radians(la2 - la1), math.radians(lo2 - lo1)
    h = math.sin(dphi / 2) ** 2 + math.cos(math.radians(la1)) * math.cos(math.radians(la2)) * math.sin(dl / 2) ** 2
    km = 2 * r * math.asin(math.sqrt(h))
    return max(0.0, 1 - km / (p or {}).get("max_km", 1.0))


@register_comparator("initials_match")
def initials_match(a, b, p):
    """'R K SHARMA' vs 'RAJESH KUMAR SHARMA': every initial-only token must match the
    corresponding token's first letter and the full tokens (surname) must agree."""
    if not _nn(a, b):
        return None
    ta, tb = a.split(), b.split()
    if len(ta) != len(tb) or not ta:
        return 0.0
    ok, any_initial = True, False
    for x, y in zip(ta, tb):
        if x == y:
            continue
        if len(x) == 1 and y.startswith(x) or len(y) == 1 and x.startswith(y):
            any_initial = True
            continue
        ok = False
    return 1.0 if ok and any_initial else (1.0 if ok else 0.0)


@register_comparator("cosine_embedding")
def cosine_embedding(a, b, p):
    """Optional: needs an embedding function registered via set_embedder(); else no evidence."""
    if not _nn(a, b) or _embedder is None:
        return None
    va, vb = _embedder(a), _embedder(b)
    num = sum(x * y for x, y in zip(va, vb))
    den = math.sqrt(sum(x * x for x in va)) * math.sqrt(sum(y * y for y in vb))
    return max(0.0, num / den) if den else None


_embedder = None


def set_embedder(fn) -> None:
    global _embedder
    _embedder = fn
