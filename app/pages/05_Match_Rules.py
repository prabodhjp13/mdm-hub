import copy
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import allowed, page, pick_domain, save_draft_button, working_cfg  # noqa: E402
from mdm.core.config import attr_names  # noqa: E402
from mdm.core.registry import COMPARATORS  # noqa: E402
from mdm.match import compile_rule  # noqa: E402
import mdm.compare  # noqa: E402,F401

user, role = page("Match Rules", "🎯")
domain = pick_domain()
cfg, _ = working_cfg(domain)
ro = not allowed(role, "edit_config")
new = copy.deepcopy(cfg)
m = new["matching"]
attrs = sorted(attr_names(cfg))

m["method"] = st.selectbox("Method", ["deterministic", "weighted", "probabilistic", "ml", "hybrid"],
                           index=["deterministic", "weighted", "probabilistic", "ml", "hybrid"].index(m["method"]),
                           disabled=ro, help="hybrid = deterministic rules first, weighted score for everything else. "
                                             "`ml` falls back to probabilistic (no ML model bundled).")

st.subheader("Thresholds")
lo, hi = st.slider("review_low … auto_match", 0.0, 1.0, (float(m["thresholds"]["review_low"]),
                                                       float(m["thresholds"]["auto_match"])), 0.01, disabled=ro)
m["thresholds"] = {"auto_match": hi, "review_low": lo}
st.caption(f"≥ {hi:.2f} merge automatically · {lo:.2f}–{hi:.2f} steward queue · < {lo:.2f} no match")

tabs = st.tabs(["Deterministic rules", "Weighted", "Probabilistic (Fellegi–Sunter)", "Anti-match rules"])
with tabs[0]:
    st.write("Ordered – **first hit wins**. Change `order` to re-sequence. Conditions are JSON: "
             "`[{\"attr\":\"pan\",\"cmp\":\"exact\"},{\"attr\":\"full_name\",\"cmp\":\"jaro_winkler\",\"min\":0.85}]`")
    rows = [{"order": i + 1, "id": r["id"], "confidence": r["confidence"], "conditions": json.dumps(r["all"])}
            for i, r in enumerate(m.get("deterministic_rules", []))]
    ed = st.data_editor(pd.DataFrame(rows, columns=["order", "id", "confidence", "conditions"]), hide_index=True,
                        width="stretch", num_rows="dynamic", disabled=ro, key="det")
    rules, err = [], None
    for r in ed.sort_values("order").to_dict("records"):
        try:
            rules.append({"id": r["id"], "confidence": float(r["confidence"]), "all": json.loads(r["conditions"])})
        except Exception as e:  # noqa: BLE001
            err = f"rule {r.get('id')}: {e}"
    if err:
        st.error(err)
    m["deterministic_rules"] = rules
with tabs[1]:
    w = m.setdefault("weighted", {"comparisons": []})
    rows = [{"attr": c["attr"], "cmp": c["cmp"], "weight": c["weight"], "params": json.dumps(c.get("params") or {})}
            for c in w.get("comparisons", [])]
    ed = st.data_editor(pd.DataFrame(rows, columns=["attr", "cmp", "weight", "params"]), hide_index=True,
                        width="stretch", num_rows="dynamic", disabled=ro, key="wt",
                        column_config={"attr": st.column_config.SelectboxColumn(options=attrs),
                                       "cmp": st.column_config.SelectboxColumn(options=sorted(COMPARATORS)),
                                       "weight": st.column_config.NumberColumn(min_value=0.0, max_value=1.0, step=0.05)})
    comps = []
    for r in ed.to_dict("records"):
        if r["attr"] and r["cmp"]:
            c = {"attr": r["attr"], "cmp": r["cmp"], "weight": float(r["weight"] or 0)}
            try:
                p = json.loads(r["params"] or "{}")
            except json.JSONDecodeError:
                p = {}
            if p:
                c["params"] = p
            comps.append(c)
    w["comparisons"] = comps
    st.caption(f"score = Σ(weight × similarity) / Σ weights.  Σ weights = {sum(c['weight'] for c in comps):.2f}. "
               "NULL similarity counts as 0 (NULL never matches NULL).")
with tabs[2]:
    p = m.setdefault("probabilistic", {})
    st.write("m/u probabilities are learned with EM on candidate pairs; output is a match weight and probability. "
             "Used when method = `probabilistic`, or as the fallback stage if a hybrid config has no `weighted` block. "
             "Comparisons default to the weighted ones.")
    p["agree_at"] = st.slider("Agreement threshold (similarity ≥)", 0.5, 1.0, float(p.get("agree_at", 0.9)), 0.01,
                              disabled=ro)
    p["prior"] = st.slider("Prior match probability", 0.001, 0.5, float(p.get("prior", 0.05)), 0.001, disabled=ro)
    st.caption("`engine: splink` is accepted in config but the native EM implementation is what runs here.")
with tabs[3]:
    rows = [{"id": r["id"], "when": r["when"]} for r in m.get("anti_rules", [])]
    ed = st.data_editor(pd.DataFrame(rows, columns=["id", "when"]), hide_index=True, width="stretch",
                        num_rows="dynamic", disabled=ro, key="anti")
    anti = []
    for r in ed.to_dict("records"):
        if r["id"] and r["when"]:
            try:
                compile_rule(r["when"])
                anti.append({"id": r["id"], "when": r["when"]})
            except Exception as e:  # noqa: BLE001
                st.error(f"{r['id']}: {e}")
    m["anti_rules"] = anti
    st.caption("SQL-ish over `a.<attr>` / `b.<attr>`. An anti-rule vetoes any positive rule. "
               "Steward cannot-link pairs are always vetoed.")
save_draft_button(domain, new, user, role)
