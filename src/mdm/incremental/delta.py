"""Change detection (hash comparison against the persisted std table) and affected-cluster logic."""
from __future__ import annotations

import pandas as pd


def detect_delta(prior_std: pd.DataFrame, new_std: pd.DataFrame) -> dict[str, set[str]]:
    old = dict(zip(prior_std.rid, prior_std.row_hash))
    new = dict(zip(new_std.rid, new_std.row_hash))
    return {
        "added": {r for r in new if r not in old},
        "changed": {r for r in new if r in old and old[r] != new[r]},
        "removed": {r for r in old if r not in new},
    }


def affected_golden_ids(prior_xref: pd.DataFrame, new_xref: pd.DataFrame, delta: dict[str, set[str]]) -> set[str]:
    """Golden IDs whose membership changed, plus those touched by a delta record, plus the prior IDs
    of removed/changed records (so their old clusters are rebuilt too)."""
    prior_pairs = set(zip(prior_xref.rid, prior_xref.golden_id))
    new_pairs = set(zip(new_xref.rid, new_xref.golden_id))
    touched = {g for r, g in new_pairs - prior_pairs}
    touched |= {g for r, g in new_pairs if r in delta["added"] | delta["changed"]}
    new_gids = set(new_xref.golden_id)
    gone_prior = {g for r, g in prior_pairs if r in delta["removed"] | delta["changed"] | delta["added"]}
    # prior IDs of records that left a cluster – if the ID survives, its golden record must be rebuilt
    touched |= {g for r, g in prior_pairs - new_pairs if g in new_gids}
    touched |= {g for g in gone_prior if g in new_gids}
    return touched
