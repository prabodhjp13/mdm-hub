"""Stage 2 – blocking. Multi-key (OR semantics), block-size guard, persisted block index."""
from __future__ import annotations

import re

import numpy as np
import pandas as pd

INDEX_COLS = ["key_no", "block_key_hash", "rid"]


def _component(std: pd.DataFrame, comp: str) -> pd.Series:
    """`full_name_phon_first3` -> first 3 chars of `full_name_phon`."""
    m = re.fullmatch(r"(.+)_first(\d+)", comp)
    if m and m.group(1) in std.columns:
        return std[m.group(1)].map(lambda v: v[: int(m.group(2))] if isinstance(v, str) else None)
    return std[comp]


def build_block_index(std: pd.DataFrame, cfg: dict) -> pd.DataFrame:
    """One row per (key, record) for records where every component of the key is non-null."""
    parts = []
    for no, key in enumerate(cfg["blocking"]["keys"]):
        comps = pd.concat([_component(std, c).astype(object) for c in key], axis=1)
        ok = comps.notna().all(axis=1)
        if not ok.any():
            continue
        joined = comps[ok].astype(str).agg("|".join, axis=1)
        h = pd.util.hash_pandas_object(f"{no}#" + joined, index=False).values
        parts.append(pd.DataFrame({"key_no": no, "block_key_hash": h, "rid": std.loc[ok, "rid"].values}))
    if not parts:
        return pd.DataFrame(columns=INDEX_COLS)
    return pd.concat(parts, ignore_index=True).drop_duplicates()


def update_block_index(old: pd.DataFrame, new_part: pd.DataFrame, drop_rids: set[str]) -> pd.DataFrame:
    keep = old[~old["rid"].isin(drop_rids)]
    if new_part.empty:          # nothing (re)indexed: concat with an object-dtype empty frame would corrupt the uint64 hashes
        return keep.reset_index(drop=True)
    return pd.concat([keep, new_part], ignore_index=True).drop_duplicates()


def block_stats(index: pd.DataFrame, max_block_size: int) -> dict:
    if index.empty:
        return {"blocks": 0, "oversized_blocks": 0, "estimated_pairs": 0, "histogram": {}, "per_key": {}, "worst": []}
    sizes = index.groupby(["key_no", "block_key_hash"]).size().rename("n").reset_index()
    sizes = sizes[sizes.n >= 2]
    ok = sizes[sizes.n <= max_block_size]
    bad = sizes[sizes.n > max_block_size]
    bins = [2, 3, 6, 11, 51, 101, 501, 1001, np.inf]
    labels = ["2", "3-5", "6-10", "11-50", "51-100", "101-500", "501-1000", ">1000"]
    hist = pd.cut(sizes.n, bins=bins, labels=labels, right=False).value_counts().reindex(labels).fillna(0)
    est = (ok.n * (ok.n - 1) // 2)
    return {
        "blocks": int(len(sizes)),
        "oversized_blocks": int(len(bad)),
        "oversized_records": int(bad.n.sum()),
        "estimated_pairs": int(est.sum()),  # before de-duplication across keys
        "per_key": {int(k): int(v) for k, v in est.groupby(ok.key_no).sum().items()},
        "histogram": {k: int(v) for k, v in hist.items()},
        "worst": [{"key_no": int(r.key_no), "size": int(r.n)} for r in bad.nlargest(5, "n").itertuples()],
    }


def generate_pairs(index: pd.DataFrame, max_block_size: int, delta_rids: set[str] | None = None) -> pd.DataFrame:
    """Candidate pairs (id_a < id_b), de-duplicated across keys. With `delta_rids`, only pairs that
    involve at least one delta record are produced (incremental runs)."""
    if index.empty:
        return pd.DataFrame(columns=["id_a", "id_b"])
    idx = index
    if delta_rids is not None:
        hot = idx[idx.rid.isin(delta_rids)][["key_no", "block_key_hash"]].drop_duplicates()
        idx = idx.merge(hot, on=["key_no", "block_key_hash"])
    codes, uniques = pd.factorize(idx["rid"])
    is_delta = np.zeros(len(uniques), dtype=bool)
    if delta_rids is not None:
        is_delta = np.isin(uniques, list(delta_rids))
    order = np.argsort(uniques.astype(str))  # rank so that id_a < id_b lexicographically
    rank = np.empty(len(uniques), dtype=np.int64)
    rank[order] = np.arange(len(uniques))
    work = pd.DataFrame({"g": idx["key_no"].astype(str) + "#" + idx["block_key_hash"].astype(str),
                         "r": rank[codes]})
    chunks = []
    n = len(uniques)
    for _, grp in work.groupby("g", sort=False):
        m = len(grp)
        if m < 2 or m > max_block_size:
            continue
        r = np.sort(grp["r"].values)
        i, j = np.triu_indices(m, 1)
        a, b = r[i], r[j]
        if delta_rids is not None:
            keep = is_delta[order[a]] | is_delta[order[b]]
            a, b = a[keep], b[keep]
        chunks.append(a * n + b)
    if not chunks:
        return pd.DataFrame(columns=["id_a", "id_b"])
    enc = np.unique(np.concatenate(chunks))
    a, b = enc // n, enc % n
    return pd.DataFrame({"id_a": uniques[order[a]], "id_b": uniques[order[b]]})
