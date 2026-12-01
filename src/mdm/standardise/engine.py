"""Stage 1 – profiling & standardisation. Output: std_<domain>."""
from __future__ import annotations

import hashlib
import re

import numpy as np
import pandas as pd

from mdm.core.config import spec
from mdm.core.registry import TRANSFORMS
from mdm.core.store import Store

from . import transforms as T

_DERIVE_FN = re.compile(r"^\s*(concat_ws|coalesce)\s*\((.*)\)\s*$", re.I | re.S)


def _split_args(s: str) -> list[str]:
    out, cur, q = [], "", None
    for ch in s:
        if q:
            cur += ch
            q = None if ch == q else q
        elif ch in "'\"":
            q = ch
            cur += ch
        elif ch == ",":
            out.append(cur.strip())
            cur = ""
        else:
            cur += ch
    out.append(cur.strip())
    return out


def eval_derive(df: pd.DataFrame, expr: str) -> pd.Series:
    """Tiny subset of Spark SQL: concat_ws(sep, cols...), coalesce(cols...), or a bare column."""
    cols = {c.upper(): c for c in df.columns}
    m = _DERIVE_FN.match(expr)
    if not m:
        c = cols.get(expr.strip().upper())
        return df[c] if c else pd.Series([None] * len(df), index=df.index, dtype=object)
    fn, args = m.group(1).lower(), _split_args(m.group(2))
    sep = None
    if fn == "concat_ws":
        sep, args = args[0].strip("'\""), args[1:]
    series = [df[cols[a.upper()]] for a in args if a.upper() in cols]
    if not series:
        return pd.Series([None] * len(df), index=df.index, dtype=object)
    frame = pd.concat(series, axis=1).astype(object)
    rows = frame.where(frame.notna(), None).values.tolist()
    if fn == "concat_ws":
        res = [sep.join(str(x).strip() for x in r if x is not None and str(x).strip()) or None for r in rows]
    else:
        res = [next((x for x in r if x is not None), None) for r in rows]
    return pd.Series(res, index=df.index, dtype=object)


def apply_chain(series: pd.Series, chain: list) -> pd.Series:
    """Apply transforms over the unique values only (memoised) – fast on repetitive columns."""
    vals = series.astype(object).where(series.notna(), None)
    uniq = pd.unique(vals.dropna())
    mapping = {}
    for u in uniq:
        x = str(u)
        for t in chain:
            if x is None:
                break
            name, arg = spec(t)
            x = TRANSFORMS[name](x, arg)
        mapping[u] = x
    return pd.Series([mapping.get(v) if v is not None else None for v in vals], index=vals.index, dtype=object)


def raw_series(df: pd.DataFrame, attr: dict, system: str) -> pd.Series:
    if attr.get("derive"):
        return eval_derive(df, attr["derive"])
    colname = (attr.get("source_cols") or {}).get(system, attr["name"].upper())
    cols = {c.upper(): c for c in df.columns}
    c = cols.get(colname.upper())
    return df[c] if c else pd.Series([None] * len(df), index=df.index, dtype=object)


def derived_key_name(attr: str, dk) -> str:
    return f"{attr}_{'phon' if spec(dk)[0] == 'phonetic' else 'tok'}"


def standardise_frame(cfg: dict, system: dict, raw: pd.DataFrame) -> pd.DataFrame:
    sys_name = system["name"]
    cols_ci = {c.upper(): c for c in raw.columns}
    out = pd.DataFrame(index=raw.index)
    out["src_system"] = sys_name
    out["src_record_id"] = raw[cols_ci[system["id_col"].upper()]].astype(str)
    out["priority"] = system["priority"]
    upd = cols_ci.get((system.get("updated_col") or "LAST_UPDATED_TS").upper())
    out["last_updated_ts"] = pd.to_datetime(raw[upd], errors="coerce") if upd else pd.NaT
    flags = [[] for _ in range(len(raw))]
    populated = np.zeros(len(raw))
    n_dq = 0
    for a in cfg["attributes"]:
        name = a["name"]
        rs = raw_series(raw, a, sys_name)
        rs = rs.where(rs.isna(), rs.astype(str))
        if not a.get("sensitive"):
            out[f"{name}_raw"] = rs
        std = apply_chain(rs, a.get("standardise", []))
        if a.get("standardise"):
            bad = (rs.notna() & rs.map(lambda v: v is not None and str(v).strip() != "")) & std.isna()
            for i in np.flatnonzero(bad.values):
                flags[i].append(f"invalid_{name}")
        out[name] = std
        for dk in a.get("derived_keys", []):
            kind = spec(dk)[0]
            fn = T.phonetic_key if kind == "phonetic" else T.token_sort_key
            out[derived_key_name(name, dk)] = std.map(lambda v, f=fn: f(v) if v is not None else None)
        if a.get("dq", True):
            n_dq += 1
            populated += std.notna().values
    out["dq_flags"] = flags
    out["dq_score"] = np.round(populated / max(n_dq, 1), 4)
    return out


def row_hashes(std: pd.DataFrame, cfg: dict) -> pd.Series:
    cols = [a["name"] for a in cfg["attributes"]]
    return pd.Series(pd.util.hash_pandas_object(std[cols].astype(str), index=False).values, index=std.index)


def standardise_domain(cfg: dict, store: Store, sample: float | None = None, seed: int = 7) -> pd.DataFrame:
    parts = []
    for system in cfg["source_systems"]:
        raw = store.read_bronze(system["table"])
        if sample and sample < 1:
            raw = raw.sample(frac=sample, random_state=seed)
        parts.append(standardise_frame(cfg, system, raw))
    std = pd.concat(parts, ignore_index=True)
    std.insert(0, "rid", std["src_system"] + ":" + std["src_record_id"])
    std = std.drop_duplicates("rid", keep="last").sort_values("rid").reset_index(drop=True)
    std["row_hash"] = row_hashes(std, cfg)
    return std


def preview(cfg: dict, attr_name: str, values: list[str]) -> pd.DataFrame:
    """Before/after preview for the UI and regex tester."""
    a = next(x for x in cfg["attributes"] if x["name"] == attr_name)
    s = pd.Series(values, dtype=object)
    return pd.DataFrame({"before": s, "after": apply_chain(s, a.get("standardise", []))})
