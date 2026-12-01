"""Stage 6 – survivorship rules.

A rule narrows the candidate records (those with a non-NULL value). The chain stops as soon as
one distinct value remains. Signature: f(cands: list[dict], attr: str, arg) -> list[dict].
`aggregate_list` is terminal and handled by the engine.
"""
from __future__ import annotations

from collections import Counter

import pandas as pd

from mdm.core.registry import register_survivorship

_TRUE = {"Y", "YES", "TRUE", "1", "T"}


def _best(cands, keyfn, reverse=False):
    keys = [keyfn(c) for c in cands]
    target = max(keys) if reverse else min(keys)
    return [c for c, k in zip(cands, keys) if k == target]


def _ts(c, field="last_updated_ts"):
    v = c.get(field)
    return pd.Timestamp.min if v is None or v is pd.NaT or v != v else pd.Timestamp(v)


@register_survivorship("source_priority")
def source_priority(cands, attr, arg=None):
    return _best(cands, lambda c: c["priority"])


@register_survivorship("most_recent")
def most_recent(cands, attr, arg=None):
    return _best(cands, _ts, reverse=True)


@register_survivorship("oldest")
def oldest(cands, attr, arg=None):
    return _best(cands, lambda c: _ts(c, arg or "last_updated_ts") if _ts(c, arg or "last_updated_ts") != pd.Timestamp.min
                 else pd.Timestamp.max)


@register_survivorship("most_frequent")
def most_frequent(cands, attr, arg=None):
    cnt = Counter(c[attr] for c in cands)
    top = max(cnt.values())
    return [c for c in cands if cnt[c[attr]] == top]


@register_survivorship("most_complete")
def most_complete(cands, attr, arg=None):
    return _best(cands, lambda c: len(str(c[attr])), reverse=True)


@register_survivorship("highest_quality")
def highest_quality(cands, attr, arg=None):
    """arg = verified-flag column (e.g. kyc_verified = Y); without arg, best DQ score."""
    if arg:
        flagged = [c for c in cands if str(c.get(arg) or "").upper() in _TRUE]
        return flagged or cands
    return _best(cands, lambda c: c.get("dq_score") or 0, reverse=True)


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return v


@register_survivorship("min")
def rule_min(cands, attr, arg=None):
    return _best(cands, lambda c: _num(c[attr]))


@register_survivorship("max")
def rule_max(cands, attr, arg=None):
    return _best(cands, lambda c: _num(c[attr]), reverse=True)


@register_survivorship("aggregate_list")
def aggregate_list(cands, attr, arg=None):
    return cands  # terminal: engine ranks distinct values


@register_survivorship("custom")
def custom(cands, attr, arg=None):
    """arg = name of a registered plugin, e.g. `@register_survivorship('my_rule')`."""
    from mdm.core.registry import SURVIVORSHIP
    return SURVIVORSHIP[arg](cands, attr, None)
