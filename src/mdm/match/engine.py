"""Stage 3 – comparison & scoring. Produces match_pair rows with rule, method, per-attribute
similarities and a JSON explanation."""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

from mdm.core.registry import COMPARATORS, MATCHERS, register_matcher

from .antirules import compile_rule
from .fellegi_sunter import FellegiSunter

PAIR_COLS = ["id_a", "id_b", "score", "rule_id", "method", "decision", "sims", "explanation", "run_id"]


class PairCtx:
    """Per-pair similarity cache so a comparison shared by several rules runs once."""

    def __init__(self, a: dict, b: dict):
        self.a, self.b, self.cache = a, b, {}

    def sim(self, c: dict):
        key = (c["attr"], c["cmp"], json.dumps(c.get("params"), sort_keys=True))
        if key not in self.cache:
            self.cache[key] = COMPARATORS[c["cmp"]](self.a.get(c["attr"]), self.b.get(c["attr"]), c.get("params"))
        return self.cache[key]


@register_matcher("deterministic")
class Deterministic:
    def __init__(self, cfg):
        self.rules = cfg["matching"].get("deterministic_rules", [])

    def fit(self, *a, **k):
        pass

    def score(self, ctx: PairCtx):
        for r in self.rules:  # ordered, first hit wins
            ok, detail = True, {}
            for c in r["all"]:
                s = ctx.sim(c)
                need = c.get("min", 1.0)
                detail[f"{c['attr']}.{c['cmp']}"] = None if s is None else round(s, 4)
                if s is None or s < need:
                    ok = False
                    break
            if ok:
                return r["confidence"], r["id"], {"rule": r["id"], "conditions": detail}
        return None


@register_matcher("weighted")
class Weighted:
    def __init__(self, cfg):
        self.cmps = cfg["matching"]["weighted"]["comparisons"]

    def fit(self, *a, **k):
        pass

    def score(self, ctx: PairCtx):
        tot = sum(c["weight"] for c in self.cmps) or 1.0
        acc, detail = 0.0, {}
        for c in self.cmps:
            s = ctx.sim(c)
            detail[c["attr"]] = None if s is None else round(s, 4)
            acc += c["weight"] * (s or 0.0)
        return acc / tot, "WEIGHTED", {"weights": {c["attr"]: c["weight"] for c in self.cmps}, "similarities": detail}


@register_matcher("probabilistic")
class Probabilistic:
    def __init__(self, cfg):
        p = cfg["matching"].get("probabilistic", {})
        cmps = p.get("comparisons") or cfg["matching"].get("weighted", {}).get("comparisons", [])
        self.cmps = cmps
        self.fs = FellegiSunter(cmps, p.get("agree_at", 0.9), p.get("prior", 0.05))

    def fit(self, sim_rows):
        self.fs.fit(sim_rows)

    def score(self, ctx: PairCtx):
        w, prob, parts = self.fs.score([ctx.sim(c) for c in self.cmps])
        return prob, "FELLEGI_SUNTER", {"match_weight": round(w, 3), "probability": round(prob, 4), "levels": parts}


class Matcher:
    def __init__(self, cfg: dict, cannot_link: set[tuple[str, str]] | None = None,
                 must_link: set[tuple[str, str]] | None = None):
        import mdm.compare  # noqa: F401
        m = cfg["matching"]
        self.method = m["method"]
        self.th = m["thresholds"]
        self.anti = [(r["id"], compile_rule(r["when"])) for r in m.get("anti_rules", [])]
        order = {"deterministic": ["deterministic"], "weighted": ["weighted"], "probabilistic": ["probabilistic"],
                 "ml": ["probabilistic"],  # optional ML matcher not bundled: falls back to probabilistic
                 "hybrid": ["deterministic", "weighted"]}[self.method]
        if self.method == "hybrid" and m.get("probabilistic") and not m.get("weighted"):
            order = ["deterministic", "probabilistic"]
        self.stages = [MATCHERS[n](cfg) for n in order]
        self.prob = next((s for s in self.stages if isinstance(s, Probabilistic)), None)
        self.cfg = cfg
        self.cannot = cannot_link or set()
        self.must = must_link or set()

    def fit_probabilistic(self, records: dict[str, dict], pairs: pd.DataFrame, limit: int = 200_000) -> None:
        if not self.prob or pairs.empty:
            return
        samp = pairs.sample(min(limit, len(pairs)), random_state=1)
        rows = [[ctx_sim for ctx_sim in (PairCtx(records[a], records[b]).sim(c) for c in self.prob.cmps)]
                for a, b in zip(samp.id_a, samp.id_b)]
        self.prob.fit(rows)

    def score_pair(self, a: dict, b: dict, ida: str, idb: str) -> dict:
        key = (ida, idb)
        if key in self.cannot:
            return {"score": 0.0, "rule_id": "STEWARD_CANNOT_LINK", "method": "steward", "decision": "VETOED",
                    "explanation": {"veto": "steward cannot-link"}}
        if key in self.must:
            return {"score": 1.0, "rule_id": "STEWARD_MUST_LINK", "method": "steward", "decision": "MUST_LINK",
                    "explanation": {"steward": "must-link"}}
        for rid, fire in self.anti:
            if fire(a, b):
                return {"score": 0.0, "rule_id": rid, "method": "anti_rule", "decision": "VETOED",
                        "explanation": {"veto": rid}}
        ctx = PairCtx(a, b)
        best = None
        for st in self.stages:
            r = st.score(ctx)
            if r is not None:
                best = (r[0], r[1], r[2], type(st).__name__.lower())
                break  # first stage that produces a result decides (deterministic hit, else weighted)
        if best is None:
            return {"score": 0.0, "rule_id": "NONE", "method": self.method, "decision": "NO_MATCH", "explanation": {}}
        score, rule_id, expl, meth = best
        dec = ("AUTO_MATCH" if score >= self.th["auto_match"]
               else "REVIEW" if score >= self.th["review_low"] else "NO_MATCH")
        sims = {f"{k[0]}.{k[1]}": (None if v is None else round(v, 4)) for k, v in ctx.cache.items()}
        return {"score": round(float(score), 4), "rule_id": rule_id, "method": meth, "decision": dec,
                "sims": sims, "explanation": expl}

    def score_pairs(self, std: pd.DataFrame, pairs: pd.DataFrame, run_id: str) -> pd.DataFrame:
        if pairs.empty:
            return pd.DataFrame(columns=PAIR_COLS)
        cols = [c for c in std.columns if c not in ("dq_flags",) and not c.endswith("_raw")]
        recs = {r["rid"]: r for r in _records(std[cols])}
        self.fit_probabilistic(recs, pairs)
        out = []
        for ida, idb in zip(pairs.id_a.values, pairs.id_b.values):
            r = self.score_pair(recs[ida], recs[idb], ida, idb)
            if r["decision"] == "NO_MATCH":
                continue  # only candidate matches are persisted
            out.append((ida, idb, r["score"], r["rule_id"], r["method"], r["decision"],
                        json.dumps(r.get("sims", {})), json.dumps(r.get("explanation", {})), run_id))
        return pd.DataFrame(out, columns=PAIR_COLS)

    def explain_pair(self, std: pd.DataFrame, ida: str, idb: str) -> dict:
        recs = {r["rid"]: r for r in _records(std[std.rid.isin([ida, idb])].drop(columns=["dq_flags"]))}
        return self.score_pair(recs[ida], recs[idb], ida, idb)


def _records(df: pd.DataFrame) -> list[dict]:
    d = df.astype(object).where(df.notna(), None)
    return d.to_dict("records")
