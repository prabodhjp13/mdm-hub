"""Cross-domain / intra-domain links -> mdm_relationship, resolved through target XREF.

Config (per domain):
  relationships:
    - {rel_type: HOLDER_OF, attr: cust_ref, target_domain: customer_individual, target_system: CBS,
       direction: target_to_self, rel_type_attr: holder_role}
`attr` holds a reference to the target record (its src_record_id, or `match_attr` of the target).
"""
from __future__ import annotations

import pandas as pd

from mdm.core.store import Store
from mdm.io.scd2 import current

COLS = ["source_domain", "from_domain", "from_gid", "to_domain", "to_gid", "rel_type", "src_system",
        "src_record_id", "run_id"]


def build_relationships(store: Store, cfg: dict, run_id: str) -> int:
    rels = cfg.get("relationships") or []
    domain = cfg["domain"]
    if not rels:
        return 0
    own = store.read_table(f"std_{domain}").merge(
        current(store.read_table(f"xref_{domain}"))[["rid", "golden_id"]], on="rid")
    rows = []
    for r in rels:
        tdom = r["target_domain"]
        if not store.has_table(f"xref_{tdom}") or r["attr"] not in own.columns:
            continue
        tstd = store.read_table(f"std_{tdom}")
        t = tstd.assign(_k=tstd[r["match_attr"]] if r.get("match_attr") else tstd["src_record_id"])
        if r.get("target_system"):
            t = t[t.src_system == r["target_system"]]
        t = t.merge(current(store.read_table(f"xref_{tdom}"))[["rid", "golden_id"]], on="rid")
        lookup = t.dropna(subset=["_k"]).drop_duplicates("_k").set_index("_k")["golden_id"]
        o = own[own[r["attr"]].notna()].copy()
        o["_to"] = o[r["attr"]].map(lookup)
        o = o[o["_to"].notna()]
        o["_type"] = (o[r["rel_type_attr"]].fillna(r["rel_type"]) if r.get("rel_type_attr") else r["rel_type"])
        o["_type"] = o["_type"].astype(str).str.upper()
        fwd = r.get("direction", "self_to_target") == "self_to_target"
        df = pd.DataFrame({
            "source_domain": domain,
            "from_domain": domain if fwd else tdom, "from_gid": o["golden_id"] if fwd else o["_to"],
            "to_domain": tdom if fwd else domain, "to_gid": o["_to"] if fwd else o["golden_id"],
            "rel_type": o["_type"], "src_system": o["src_system"], "src_record_id": o["src_record_id"],
            "run_id": run_id})
        rows.append(df.drop_duplicates(["from_gid", "to_gid", "rel_type"]))
    new = pd.concat(rows, ignore_index=True) if rows else pd.DataFrame(columns=COLS)
    old = store.read_or_empty("mdm_relationship", COLS)
    out = pd.concat([old[old.source_domain != domain], new], ignore_index=True)
    store.write_table("mdm_relationship", out[COLS])
    return len(new)
