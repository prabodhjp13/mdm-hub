"""UCIC / golden-record lookup logic (shared by the FastAPI service, the CLI and the Streamlit app)."""
from __future__ import annotations

import json

import pandas as pd

from mdm.core.config import ConfigStore
from mdm.core.masking import mask_frame, mask_record
from mdm.core.store import Store
from mdm.identity import resolve
from mdm.io import current


def _cfg(store: Store, domain: str) -> dict | None:
    try:
        return ConfigStore(store).get_active(domain)[0]
    except LookupError:
        return None


def lookup_golden(store: Store, domain: str, golden_id: str, mask: bool = True) -> dict:
    """Resolve any historical ID to the current one and return the golden record, members and lineage.
    Sensitive attributes (PAN, Aadhaar token ...) are masked unless mask=False (privileged callers only)."""
    cur = resolve(store, domain, golden_id)
    gold = current(store.read_table(f"golden_{domain}"))
    row = gold[gold.golden_id == cur]
    if row.empty:
        status = store.query("SELECT status FROM golden_status WHERE domain=? AND golden_id=?", (domain, cur))
        return {"requested_id": golden_id, "golden_id": cur, "found": False,
                "status": status.iloc[0, 0] if len(status) else "UNKNOWN"}
    rec = {k: (None if pd.isna(v) else v) for k, v in row.iloc[0].to_dict().items()}
    cfg = _cfg(store, domain)
    if mask and cfg:
        rec = mask_record(rec, cfg)
    for k, v in rec.items():
        if isinstance(v, str) and v.startswith("[") and k.startswith("all_"):
            rec[k] = json.loads(v)
    xref = current(store.read_table(f"xref_{domain}"))
    members = xref[xref.golden_id == cur][["src_system", "src_record_id"]].to_dict("records")
    lin = store.query("SELECT old_id, new_id, action, run_id, ts FROM golden_id_lineage WHERE domain=? AND "
                      "(old_id=? OR new_id=?) ORDER BY ts", (domain, cur, cur))
    return {"requested_id": golden_id, "golden_id": cur, "found": True, "status": "ACTIVE", "golden": rec,
            "members": members, "lineage": lin.to_dict("records")}


def search(store: Store, domain: str, term: str, limit: int = 50, mask: bool = True) -> pd.DataFrame:
    """Search golden records by golden ID or any attribute value (PAN, mobile, name...). Masked by default."""
    gold = current(store.read_table(f"golden_{domain}"))
    t = term.strip().upper()
    if not t:
        return gold.head(0)
    skip = {c for c in gold.columns if "__" in c} | {"domain", "row_hash", "valid_from", "valid_to", "is_current"}
    cols = [c for c in gold.columns if c not in skip]
    hit = pd.Series(False, index=gold.index)
    for c in cols:
        hit |= gold[c].astype(str).str.upper().str.contains(t, regex=False, na=False)
    out = gold[hit][cols].head(limit)
    cfg = _cfg(store, domain)
    if mask and cfg:
        out = mask_frame(out, cfg)
    return out.astype(object).where(out.notna(), None)


def relationships_of(store: Store, golden_id: str) -> pd.DataFrame:
    if not store.has_table("mdm_relationship"):
        return pd.DataFrame()
    rel = store.read_table("mdm_relationship")
    return rel[(rel.from_gid == golden_id) | (rel.to_gid == golden_id)]
