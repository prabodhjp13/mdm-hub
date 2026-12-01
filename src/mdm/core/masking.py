"""PII masking. Attributes flagged `sensitive: true` in the domain config are masked by default."""
from __future__ import annotations

import pandas as pd


def mask_value(v, keep: int = 4):
    if v is None or (isinstance(v, float) and v != v):
        return v
    s = str(v)
    return "*" * max(len(s) - keep, 0) + s[-keep:] if len(s) > keep else "*" * len(s)


def sensitive_attrs(cfg: dict) -> set[str]:
    return {a["name"] for a in cfg["attributes"] if a.get("sensitive")}


def mask_frame(df: pd.DataFrame, cfg: dict) -> pd.DataFrame:
    out = df.copy()
    for a in sensitive_attrs(cfg):
        if a in out.columns:
            out[a] = out[a].map(mask_value)
    return out


def mask_record(rec: dict, cfg: dict) -> dict:
    s = sensitive_attrs(cfg)
    return {k: (mask_value(v) if k in s else v) for k, v in rec.items()}
