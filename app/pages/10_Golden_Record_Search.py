import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import allowed, cfg_store, get_store, page, pick_domain, show, unmask_toggle  # noqa: E402
from mdm.api import service  # noqa: E402
from mdm.core.masking import mask_value  # noqa: E402

user, role = page("UCIC / Golden Record Search", "🔎")
domain = pick_domain()
unmask = unmask_toggle(role)
store = get_store()
if not store.has_table(f"golden_{domain}"):
    st.info("No golden records yet – run the domain first.")
    st.stop()
cfg, _ = cfg_store().get_active(domain)
do_unmask = unmask and allowed(role, "unmask")
if do_unmask:
    st.sidebar.warning("PII unmasked – access is logged.")

q = st.text_input("Search by golden ID (any historical ID works), PAN, mobile, name, email …")
res = service.search(store, domain, q, 50, mask=not do_unmask) if q else pd.DataFrame()
if q and res.empty:
    # maybe a retired ID
    try:
        r = service.lookup_golden(store, domain, q.strip().upper(), mask=not do_unmask)
        if r["found"] and r["golden_id"] != q.strip().upper():
            st.info(f"`{q}` was merged – resolves to **{r['golden_id']}**")
            res = service.search(store, domain, r["golden_id"], 5, mask=not do_unmask)
    except Exception:  # noqa: BLE001
        pass
if q:
    st.write(f"{len(res)} match(es)")
    st.dataframe(res, hide_index=True, width="stretch")
if res.empty:
    st.stop()

gid = st.selectbox("Open", res.golden_id.tolist())
if do_unmask:
    store.audit(user, "PII_UNMASK_VIEW", domain, gid)
r = service.lookup_golden(store, domain, gid, mask=not do_unmask)
t1, t2, t3, t4, t5 = st.tabs(["Golden record", "Members", "Lineage", "History (SCD-2)", "Relationships"])
with t1:
    g = r["golden"]
    attrs = [k for k in g if "__" not in k and k not in ("golden_id", "domain", "row_hash", "valid_from", "valid_to", "is_current")]
    rows = [{"attribute": k, "value": g[k], "source": f"{g.get(k + '__src_system')}:{g.get(k + '__src_record_id')}"
             if g.get(k + "__src_system") else None, "rule": g.get(k + "__rule")} for k in attrs]
    st.dataframe(pd.DataFrame(rows).astype(str), hide_index=True, width="stretch")
    st.caption("Every value traces back to a source record and the survivorship rule that picked it.")
with t2:
    mem = pd.DataFrame(r["members"])
    std = store.read_table(f"std_{domain}")
    mem["rid"] = mem.src_system + ":" + mem.src_record_id
    full = std[std.rid.isin(mem.rid)]
    cols = ["rid", "priority", "last_updated_ts", "dq_score"] + [a["name"] for a in cfg["attributes"] if a["name"] != "kyc_verified"]
    v = full[[c for c in cols if c in full.columns]].copy()
    for c in v.columns:
        if c in {a["name"] for a in cfg["attributes"] if a.get("sensitive")} and not do_unmask:
            v[c] = v[c].map(mask_value)
    st.dataframe(v.astype(str), hide_index=True, width="stretch")
    pairs = store.read_table(f"match_pair_{domain}")
    ids = set(mem.rid)
    pp = pairs[pairs.id_a.isin(ids) & pairs.id_b.isin(ids)][["id_a", "id_b", "score", "rule_id", "decision"]]
    st.write("**Why they are together** (pair → rule → score)")
    st.dataframe(pp, hide_index=True, width="stretch")
with t3:
    st.dataframe(pd.DataFrame(r["lineage"]), hide_index=True, width="stretch")
    if not r["lineage"]:
        st.caption("No merge/split events: this ID has been stable since it was issued.")
with t4:
    hist = store.read_table(f"golden_{domain}")
    h = hist[hist.golden_id == r["golden_id"]]
    keep = [c for c in h.columns if "__" not in c and c not in ("domain", "row_hash")]
    h = h[keep].copy()
    for c in h.columns:
        if c in {a["name"] for a in cfg["attributes"] if a.get("sensitive")} and not do_unmask:
            h[c] = h[c].map(mask_value)
    st.dataframe(h.astype(str), hide_index=True, width="stretch")
with t5:
    rel = service.relationships_of(store, r["golden_id"])
    st.dataframe(rel.drop(columns=["run_id"], errors="ignore"), hide_index=True, width="stretch")
    if rel.empty:
        st.caption("No relationships recorded (run the dependent domains, e.g. account).")
