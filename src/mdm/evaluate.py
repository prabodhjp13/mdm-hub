"""Accuracy KPIs: pairwise precision / recall / F1 against ground truth (or a labelled gold set)."""
from __future__ import annotations

import pandas as pd


def _pairs_from_groups(df: pd.DataFrame, key: str) -> int:
    n = df.groupby(key).size()
    return int((n * (n - 1) // 2).sum())


def pairwise_metrics(xref: pd.DataFrame, truth: pd.DataFrame) -> dict:
    """xref: rid, golden_id.  truth: rid, true_id."""
    df = xref[["rid", "golden_id"]].merge(truth[["rid", "true_id"]], on="rid")
    tp = _pairs_from_groups(df.assign(k=df.golden_id.astype(str) + "|" + df.true_id.astype(str)), "k")
    pred, actual = _pairs_from_groups(df, "golden_id"), _pairs_from_groups(df, "true_id")
    p = tp / pred if pred else 1.0
    r = tp / actual if actual else 1.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return {"records": len(df), "precision": round(p, 4), "recall": round(r, 4), "f1": round(f1, 4),
            "true_pairs": actual, "predicted_pairs": pred, "correct_pairs": tp}


def operational_kpis(std: pd.DataFrame, xref: pd.DataFrame, golden: pd.DataFrame) -> dict:
    n = len(std)
    gids = xref.golden_id.nunique()
    return {"source_records": n, "golden_records": int(gids),
            "duplicate_rate": round(1 - gids / n, 4) if n else 0.0,
            "ucic_coverage": round(xref.rid.isin(std.rid).mean(), 4) if n else 0.0,
            "avg_dq_score": round(float(std.dq_score.mean()), 4) if n else 0.0}
