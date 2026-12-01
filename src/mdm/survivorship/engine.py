"""Builds golden_<domain> with per-attribute lineage (src_system, src_record_id, rule_applied)."""
from __future__ import annotations

import json
from collections import Counter

import pandas as pd

from mdm.core.config import spec
from mdm.core.registry import SURVIVORSHIP

from . import rules  # noqa: F401


def _chain_for(cfg: dict, name: str):
    s = cfg["survivorship"]
    entry = (s.get("attributes") or {}).get(name)
    if isinstance(entry, dict):
        return entry["rules"], entry.get("from", name)
    return (entry if entry is not None else s.get("default", ["source_priority", "most_recent"])), name


def golden_attributes(cfg: dict) -> list[tuple[str, str, list]]:
    """[(golden_attr_name, source_attr, chain)] – every attribute plus any extra survivorship targets."""
    out = []
    names = [a["name"] for a in cfg["attributes"]]
    for n in names:
        chain, src = _chain_for(cfg, n)
        out.append((n, src, chain))
    for n, v in (cfg["survivorship"].get("attributes") or {}).items():
        if n not in names:
            chain, src = _chain_for(cfg, n)
            out.append((n, src, chain))
    return out


def survive_attribute(members: list[dict], src_attr: str, chain: list, override=None):
    """Returns (value, src_system, src_record_id, rule_applied)."""
    if override is not None:
        return override, "STEWARD", None, "steward_override"
    cands = [m for m in members if m.get(src_attr) is not None]
    if not cands:
        return None, None, None, None
    cands = sorted(cands, key=lambda m: m["rid"])
    applied = "single_value"
    if chain and spec(chain[-1])[0] == "aggregate_list":
        cnt = Counter(c[src_attr] for c in cands)
        ranked = sorted(cnt, key=lambda v: (-cnt[v], v))  # most frequent first
        return json.dumps(ranked), cands[0]["src_system"], cands[0]["src_record_id"], "aggregate_list"
    for r in chain:
        if len({c[src_attr] for c in cands}) <= 1:
            break
        name, arg = spec(r)
        narrowed = SURVIVORSHIP[name](cands, src_attr, arg)
        if narrowed and len(narrowed) < len(cands):
            applied = name
        cands = narrowed or cands
    if len({c[src_attr] for c in cands}) > 1:
        applied = (applied + "+tiebreak") if applied != "single_value" else "tiebreak"
    win = sorted(cands, key=lambda m: m["rid"])[0]
    return win[src_attr], win["src_system"], win["src_record_id"], applied


def build_golden(cfg: dict, std: pd.DataFrame, xref: pd.DataFrame, overrides: dict[tuple[str, str], str] | None = None,
                 only_golden_ids: set[str] | None = None) -> pd.DataFrame:
    overrides = overrides or {}
    attrs = golden_attributes(cfg)
    need = {"rid", "src_system", "src_record_id", "priority", "last_updated_ts", "dq_score"} | {a[1] for a in attrs}
    flag_cols = {spec(r)[1] for _, _, ch in attrs for r in ch if spec(r)[0] == "highest_quality" and spec(r)[1]}
    df = std[[c for c in std.columns if c in need | flag_cols]].merge(xref[["rid", "golden_id"]], on="rid")
    if only_golden_ids is not None:
        df = df[df.golden_id.isin(only_golden_ids)]
    df = df.astype(object).where(df.notna(), None)
    rows = []
    for gid, grp in df.groupby("golden_id", sort=True):
        members = grp.to_dict("records")
        row = {"golden_id": gid, "domain": cfg["domain"], "member_count": len(members),
               "member_systems": ",".join(sorted({m["src_system"] for m in members}))}
        for name, src, chain in attrs:
            v, s, r, rule = survive_attribute(members, src, chain, overrides.get((gid, name)))
            row[name] = v
            row[f"{name}__src_system"] = s
            row[f"{name}__src_record_id"] = r
            row[f"{name}__rule"] = rule
        rows.append(row)
    return pd.DataFrame(rows)
