import random

import pytest

from mdm.compare import comparators as C
from mdm.match import FellegiSunter, Matcher, compile_rule


def test_null_never_matches_null():
    assert C.exact(None, None, None) is None
    assert C.exact_null_safe(None, None, None) == 0.0
    assert C.jaro_winkler(None, "A", None) is None


def test_date_tolerance_dm_swap():
    assert C.date_tolerance("1990-03-07", "1990-07-03", {"allow_dm_swap": True}) == 1.0
    assert C.date_tolerance("1990-03-07", "1990-07-03", {}) == 0.0
    assert C.date_tolerance("1990-03-07", "1990-03-09", {"days": 2}) == 1.0


def test_initials_and_token_comparators():
    assert C.initials_match("R K SHARMA", "RAJESH KUMAR SHARMA", None) == 1.0
    assert C.initials_match("R K SHARMA", "RAJESH KUMAR VERMA", None) == 0.0
    assert C.token_sort_ratio("RAJESH KUMAR", "KUMAR RAJESH", None) == 1.0
    assert C.jaccard_ngram("MG ROAD", "MG ROAD", {"q": 3}) == 1.0
    assert 0 < C.geo_distance_km("19.0,72.0", "19.001,72.0", {"max_km": 1}) < 1


def test_anti_rule_expressions():
    pan_conflict = compile_rule("a.pan IS NOT NULL AND b.pan IS NOT NULL AND a.pan <> b.pan")
    assert pan_conflict({"pan": "X"}, {"pan": "Y"}) is True
    assert pan_conflict({"pan": "X"}, {"pan": None}) is False
    gap = compile_rule("abs(year(a.dob) - year(b.dob)) > 2")
    assert gap({"dob": "1980-01-01"}, {"dob": "1990-01-01"}) is True
    assert gap({"dob": None}, {"dob": "1990-01-01"}) is False      # NULL arithmetic never fires


@pytest.mark.parametrize("bad", ["__import__('os').system('x')", "a.__class__", "open('f')", "[x for x in a.pan]"])
def test_anti_rule_rejects_unsafe_code(bad):
    with pytest.raises((ValueError, SyntaxError)):
        compile_rule(bad)


def _cfg(method="hybrid"):
    return {"matching": {
        "method": method,
        "deterministic_rules": [{"id": "D1", "confidence": 0.99,
                                 "all": [{"attr": "pan", "cmp": "exact"},
                                         {"attr": "name", "cmp": "jaro_winkler", "min": 0.85}]}],
        "weighted": {"comparisons": [{"attr": "name", "cmp": "jaro_winkler", "weight": 0.6},
                                     {"attr": "mobile", "cmp": "exact_null_safe", "weight": 0.4}]},
        "anti_rules": [{"id": "X1", "when": "a.pan IS NOT NULL AND b.pan IS NOT NULL AND a.pan <> b.pan"}],
        "thresholds": {"auto_match": 0.92, "review_low": 0.75}}}


def test_matcher_rule_veto_and_bands():
    m = Matcher(_cfg())
    a = {"pan": "P1", "name": "RAJESH KUMAR", "mobile": "9876501234"}
    r = m.score_pair(a, {"pan": "P1", "name": "RAJESH KUMAR", "mobile": None}, "a", "b")
    assert (r["rule_id"], r["decision"]) == ("D1", "AUTO_MATCH")
    assert m.score_pair(a, {"pan": "P2", "name": "RAJESH KUMAR", "mobile": "9876501234"}, "a", "b")["decision"] == "VETOED"
    r = m.score_pair({"pan": None, "name": "RAJESH KUMAR", "mobile": "9"},
                     {"pan": None, "name": "RAJESH KUMAR", "mobile": "9"}, "a", "b")
    assert r["rule_id"] == "WEIGHTED" and r["decision"] == "AUTO_MATCH"
    r = m.score_pair({"name": "RAJESH KUMAR", "mobile": None}, {"name": "RAJESH KUMAR", "mobile": None}, "a", "b")
    assert r["decision"] == "NO_MATCH"          # 0.6 < review_low: NULL mobile adds no evidence


def test_steward_links_override_everything():
    m = Matcher(_cfg(), cannot_link={("a", "b")}, must_link={("c", "d")})
    assert m.score_pair({}, {}, "a", "b")["decision"] == "VETOED"
    assert m.score_pair({}, {}, "c", "d")["decision"] == "MUST_LINK"


def test_fellegi_sunter_em_learns_discriminating_fields():
    rnd = random.Random(1)
    rows = []
    for _ in range(600):      # matches: agree mostly
        rows.append([1.0 if rnd.random() < .95 else 0.0, 1.0 if rnd.random() < .9 else 0.0,
                     1.0 if rnd.random() < .6 else 0.0])
    for _ in range(3000):     # non-matches: agree rarely
        rows.append([1.0 if rnd.random() < .02 else 0.0, 1.0 if rnd.random() < .01 else 0.0,
                     1.0 if rnd.random() < .01 else 0.0])
    fs = FellegiSunter([{"attr": "name", "cmp": "x"}, {"attr": "dob", "cmp": "x"}, {"attr": "mobile", "cmp": "x"}])
    fs.fit(rows)
    assert fs.fitted and all(fs.m > fs.u)
    _, p_hi, _ = fs.score([1.0, 1.0, 1.0])
    _, p_lo, _ = fs.score([0.0, 0.0, 0.0])
    assert p_hi > 0.9 > 0.1 > p_lo
    w, p, _ = fs.score([None, None, None])           # no evidence -> prior
    assert w == 0.0 and abs(p - fs.prior) < 1e-9
