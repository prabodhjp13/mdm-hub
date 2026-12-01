import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import allowed, get_store, page, pick_domain, save_draft_button, unmask_toggle, working_cfg  # noqa: E402
from mdm.core.config import spec  # noqa: E402
from mdm.core.masking import mask_value  # noqa: E402
from mdm.core.registry import SURVIVORSHIP  # noqa: E402
from mdm.io import current  # noqa: E402
from mdm.survivorship import golden_attributes, survive_attribute  # noqa: E402

user, role = page("Survivorship", "👑")
domain = pick_domain()
cfg, _ = working_cfg(domain)
unmask = unmask_toggle(role)
store = get_store()
ro = not allowed(role, "edit_config")
new = copy.deepcopy(cfg)
rule_names = sorted(set(SURVIVORSHIP) | {"steward_override"})

st.write("Per attribute, rules run **in order** until one distinct value remains. "
         "`steward_override` always wins and is set in the Steward Queue.")
default = st.multiselect("Default chain", [r for r in rule_names if r != "steward_override"],
                         default=[spec(r)[0] for r in new["survivorship"].get("default", [])], disabled=ro)
new["survivorship"]["default"] = default

attrs = new["survivorship"].setdefault("attributes", {})
rows = []
for name, src, chain in golden_attributes(cfg):
    rows.append({"golden attribute": name, "from": src,
                 "chain": ", ".join(spec(r)[0] + (f":{spec(r)[1]}" if spec(r)[1] else "") for r in chain)})
st.caption("Chain syntax: comma separated, `highest_quality:kyc_verified` passes an argument, `custom:<plugin>` runs a registered plugin.")
ed = st.data_editor(pd.DataFrame(rows), hide_index=True, width="stretch", disabled=ro or ["golden attribute", "from"],
                    key="surv")
errs = []
for r in ed.to_dict("records"):
    chain = []
    for tok in [t.strip() for t in r["chain"].split(",") if t.strip()]:
        n, _, arg = tok.partition(":")
        if n not in SURVIVORSHIP and n != "steward_override":
            errs.append(f"{r['golden attribute']}: unknown rule '{n}'")
        chain.append({n: arg} if arg else n)
    name, src = r["golden attribute"], r["from"]
    if name == src:
        if chain == default or not chain:
            attrs.pop(name, None)
        else:
            attrs[name] = chain
    else:
        attrs[name] = {"from": src, "rules": chain}
for e in errs:
    st.error(e)

st.subheader("Preview a golden record")
if store.has_table(f"xref_{domain}"):
    xr = current(store.read_table(f"xref_{domain}"))
    multi = xr[xr.cluster_size > 1].golden_id.drop_duplicates()
    gid = st.selectbox("Golden ID (multi-record clusters)", multi.head(300).tolist())
    if gid:
        std = store.read_table(f"std_{domain}")
        mem = std[std.rid.isin(xr[xr.golden_id == gid].rid)]
        recs = mem.astype(object).where(mem.notna(), None).to_dict("records")
        sens = {a["name"] for a in cfg["attributes"] if a.get("sensitive")}
        show = lambda n, v: v if (n not in sens or (unmask and allowed(role, "unmask"))) else mask_value(v)
        st.write("**Member records**")
        cols = ["rid", "priority", "last_updated_ts"] + [a["name"] for a in cfg["attributes"] if a["name"] != "kyc_verified"][:8]
        mv = mem[[c for c in cols if c in mem.columns]].copy()
        for c in mv.columns:
            if c in sens:
                mv[c] = [show(c, v) for v in mv[c]]
        st.dataframe(mv, hide_index=True, width="stretch")
        out = []
        tmp = copy.deepcopy(new)
        for name, src, chain in golden_attributes(tmp):
            v, s, r_, rule = survive_attribute(recs, src, chain)
            out.append({"attribute": name, "value": show(name, v) if not (isinstance(v, str) and v.startswith("[")) else v,
                        "from": f"{s}:{r_}" if s else None, "rule": rule})
        st.write("**Golden record with the rule chain above (DRAFT)**")
        st.dataframe(pd.DataFrame(out), hide_index=True, width="stretch")
else:
    st.info("Run the domain once to preview golden records from real clusters.")
save_draft_button(domain, new, user, role)
