import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import (allowed, cfg_store, get_store, pick_domain, page, save_draft_button,  # noqa: E402
                               working_cfg)
from mdm.core.config import dump_yaml  # noqa: E402

user, role = page("Domains & Sources", "🗂️")
domain = pick_domain()
cfg, draft_v = working_cfg(domain)
st.caption(f"Editing **{domain}** · " + (f"DRAFT v{draft_v}" if draft_v else "based on ACTIVE (a save creates a new DRAFT)"))

st.subheader("Source systems")
src = pd.DataFrame(cfg["source_systems"])
src_ed = st.data_editor(src, hide_index=True, width="stretch", disabled=not allowed(role, "edit_config"),
                        num_rows="dynamic", key="src")
st.caption("Lower priority number = more trusted. `table` maps to data/bronze/<name>.csv|parquet "
           "(a Delta table on Databricks).")

st.subheader("Attribute ↔ source column mapping")
rows = []
for a in cfg["attributes"]:
    r = {"attribute": a["name"], "sensitive": bool(a.get("sensitive")), "dq": a.get("dq", True),
         "derive": a.get("derive", "")}
    for s in cfg["source_systems"]:
        r[s["name"]] = (a.get("source_cols") or {}).get(s["name"], "" if a.get("derive") else a["name"].upper())
    rows.append(r)
map_ed = st.data_editor(pd.DataFrame(rows), hide_index=True, width="stretch",
                        disabled=["attribute"] if allowed(role, "edit_config") else True, key="map")
st.caption("A blank mapping falls back to a column named like the attribute. A `derive` expression "
           "(`concat_ws(' ', A, B)`, `coalesce(A, B)`) overrides column mapping.")

new = copy.deepcopy(cfg)
new["source_systems"] = [{k: (int(v) if k == "priority" else v) for k, v in r.items()
                          if v is not None and v == v and k in ("name", "table", "priority", "id_col", "updated_col") and v != ""}
                         for r in src_ed.to_dict("records")]
by_name = {a["name"]: a for a in new["attributes"]}
for r in map_ed.to_dict("records"):
    a = by_name[r["attribute"]]
    a["sensitive"] = bool(r["sensitive"])
    a["dq"] = bool(r["dq"])
    if r["derive"]:
        a["derive"] = r["derive"]
    else:
        a.pop("derive", None)
    default = a["name"].upper()
    cols = {s["name"]: r[s["name"]] for s in new["source_systems"] if r.get(s["name"]) and r[s["name"]] != default}
    if cols:
        a["source_cols"] = cols
    else:
        a.pop("source_cols", None)
for a in new["attributes"]:
    for k in ("sensitive", "dq"):
        if (k == "sensitive" and not a[k]) or (k == "dq" and a[k]):
            a.pop(k)
save_draft_button(domain, new, user, role)

st.divider()
with st.expander("New domain from an existing one (configuration only – no code changes)"):
    base = st.selectbox("Start from", [d for d in cfg_store().s.query("SELECT DISTINCT domain FROM mdm_config").domain],
                        key="base")
    name = st.text_input("New domain name", placeholder="e.g. merchant").strip().lower()
    if st.button("Create DRAFT", disabled=not (name and allowed(role, "edit_config"))):
        try:
            c, _ = cfg_store().working(base)
            c = copy.deepcopy(c)
            c["domain"] = name
            v = cfg_store().save_draft(name, c, user, f"cloned from {base}")
            st.success(f"Created {name} DRAFT v{v}. Edit it here, then submit → approve → activate.")
        except Exception as e:  # noqa: BLE001
            st.error(str(e))

with st.expander("Full config (YAML)"):
    st.code(dump_yaml(cfg), language="yaml")
