"""Stage 3 on Spark: candidate pairs joined to both records, scored in Arrow batches (mapInPandas) with the same
Matcher the pandas engine uses (so rules, anti-rules and thresholds behave identically). Only the config dict,
steward link sets and fitted Fellegi–Sunter parameters travel to the executors."""
from __future__ import annotations

import json
from typing import Iterator

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from mdm.match import PAIR_COLS, Matcher

PAIR_SCHEMA = StructType([StructField(c, DoubleType() if c == "score" else StringType()) for c in PAIR_COLS])
SKIP = {"dq_flags", "last_updated_ts", "priority", "dq_score", "row_hash"}


def _feature_cols(std: DataFrame) -> list[str]:
    return [c for c in std.columns if c not in SKIP and not c.endswith("_raw")]


def _joined(std: DataFrame, pairs: DataFrame) -> DataFrame:
    cols = _feature_cols(std)
    a = std.select(*[F.col(c).alias(f"a__{c}") for c in cols])
    b = std.select(*[F.col(c).alias(f"b__{c}") for c in cols])
    return (pairs.join(a, pairs.id_a == a["a__rid"]).join(b, pairs.id_b == b["b__rid"]))


def fit_probabilistic(cfg: dict, std: DataFrame, pairs: DataFrame, limit: int = 100_000) -> dict | None:
    m = Matcher(cfg)
    if not m.prob:
        return None
    n = pairs.count()
    samp = pairs.sample(fraction=min(1.0, limit / max(n, 1)), seed=1)
    ids = samp.select("id_a").union(samp.select("id_b")).distinct()
    rows = std.join(F.broadcast(ids), std.rid == ids.id_a, "left_semi")
    pdf = rows.select(*_feature_cols(std)).toPandas()
    recs = {r["rid"]: r for r in pdf.astype(object).where(pdf.notna(), None).to_dict("records")}
    m.fit_probabilistic(recs, samp.toPandas())
    fs = m.prob.fs
    return {"m": fs.m.tolist(), "u": fs.u.tolist(), "prior": fs.prior, "fitted": fs.fitted}


def score_pairs(cfg: dict, std: DataFrame, pairs: DataFrame, run_id: str, must: set, cannot: set) -> DataFrame:
    fitted = fit_probabilistic(cfg, std, pairs)
    cols = _feature_cols(std)
    joined = _joined(std, pairs)

    def run(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        matcher = Matcher(cfg, cannot, must)
        if fitted and matcher.prob:
            fs = matcher.prob.fs
            fs.m, fs.u, fs.prior, fs.fitted = np.array(fitted["m"]), np.array(fitted["u"]), fitted["prior"], True
        for pdf in batches:
            pdf = pdf.astype(object).where(pdf.notna(), None)
            out = []
            for row in pdf.to_dict("records"):
                a = {c: row[f"a__{c}"] for c in cols}
                b = {c: row[f"b__{c}"] for c in cols}
                r = matcher.score_pair(a, b, row["id_a"], row["id_b"])
                if r["decision"] == "NO_MATCH":
                    continue
                out.append((row["id_a"], row["id_b"], r["score"], r["rule_id"], r["method"], r["decision"],
                            json.dumps(r.get("sims", {})), json.dumps(r.get("explanation", {})), run_id))
            yield pd.DataFrame(out, columns=PAIR_COLS)

    return joined.mapInPandas(run, PAIR_SCHEMA)
