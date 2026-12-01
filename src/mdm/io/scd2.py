"""SCD-2 utilities for xref_<domain> and golden_<domain> (valid_from / valid_to / is_current)."""
from __future__ import annotations

import pandas as pd

SCD_COLS = ["valid_from", "valid_to", "is_current", "row_hash"]


def _hash(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    return pd.Series(pd.util.hash_pandas_object(df[cols].astype(str), index=False).values, index=df.index)


def current(df: pd.DataFrame) -> pd.DataFrame:
    return df[df["is_current"]] if len(df) else df


def scd2_apply(existing: pd.DataFrame | None, new: pd.DataFrame, key: str, tracked: list[str], ts: str,
               scope: set[str] | None = None) -> tuple[pd.DataFrame, dict]:
    """Close changed/removed current rows and open new versions. `scope` limits which existing keys
    may be closed (used by incremental runs that rebuild only affected golden records)."""
    new = new.copy()
    if key not in new.columns:          # empty rebuild scope (e.g. an incremental run with no changes)
        new[key] = pd.Series(dtype=object)
    new["row_hash"] = _hash(new, tracked) if len(new) else pd.Series(dtype="uint64")
    if existing is None or existing.empty:
        out = new.assign(valid_from=ts, valid_to=None, is_current=True)
        return out, {"inserted": len(new), "updated": 0, "closed": 0}
    cur, hist = existing[existing.is_current], existing[~existing.is_current]
    old_h = dict(zip(cur[key], cur["row_hash"]))
    new_h = dict(zip(new[key], new["row_hash"]))
    changed = {k for k, h in new_h.items() if k in old_h and old_h[k] != h}
    added = {k for k in new_h if k not in old_h}
    removed = {k for k in old_h if k not in new_h and (scope is None or k in scope)}
    to_close = changed | removed
    closed = cur[cur[key].isin(to_close)].assign(valid_to=ts, is_current=False)
    keep = cur[~cur[key].isin(to_close)]
    opened = new[new[key].isin(changed | added)].assign(valid_from=ts, valid_to=None, is_current=True)
    parts = [p for p in (hist, closed, keep, opened) if len(p)]
    out = pd.concat(parts, ignore_index=True) if parts else existing.iloc[0:0]
    return out, {"inserted": len(added), "updated": len(changed), "closed": len(removed)}
