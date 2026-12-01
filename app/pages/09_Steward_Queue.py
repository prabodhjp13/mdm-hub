import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components import jobs  # noqa: E402
from components.common import (allowed, cfg_store, get_store, need, page, pick_domain, unmask_toggle)  # noqa: E402
from mdm.core.masking import mask_value  # noqa: E402
from mdm.io import current  # noqa: E402
from mdm.steward import decide_pair, force_link, open_tasks, set_override  # noqa: E402

user, role = page("Steward Queue", "🧑‍⚖️")
domain = pick_domain()
unmask = unmask_toggle(role)
store = get_store()
cfg, _ = cfg_store().get_active(domain)
sens = {a["name"] for a in cfg["attributes"] if a.get("sensitive")}
can = allowed(role, "steward")
if not can:
    st.info("Read-only. Deciding tasks needs DATA_STEWARD or MDM_ADMIN.")

tasks = open_tasks(store, domain)
now = pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%S")
m1, m2, m3 = st.columns(3)
m1.metric("Open", len(tasks))
m2.metric("Past SLA", int((tasks.due_ts < now).sum()) if len(tasks) else 0)
m3.metric("Decisions recorded", int(store.query("SELECT COUNT(*) n FROM steward_decision WHERE domain=?", (domain,)).n[0]))

if not store.has_table(f"std_{domain}"):
    st.info("No data yet – run the domain first.")
    st.stop()
std = store.read_table(f"std_{domain}").set_index("rid")
shown = [a["name"] for a in cfg["attributes"] if a["name"] != "kyc_verified"] + ["src_system", "last_updated_ts"]


def record_view(rids):
    df = std.loc[[r for r in rids if r in std.index], [c for c in shown if c in std.columns]].copy()
    for c in df.columns:
        if c in sens and not (unmask and allowed(role, "unmask")):
            df[c] = df[c].map(mask_value)
    return df.astype(str).T


tab1, tab2, tab3, tab4 = st.tabs(["Grey-zone pairs", "Oversized clusters", "Manual merge / split", "Attribute override"])

with tab1:
    pairs = tasks[tasks.task_type == "PAIR_REVIEW"]
    if pairs.empty:
        st.success("No pairs waiting for review.")
    else:
        st.caption("Ordered by SLA due date, then score. 'Match' = persistent must-link; 'Not a match' = persistent cannot-link.")
        n = st.number_input("Show", 1, 50, 5)
        for t in pairs.head(int(n)).itertuples():
            late = t.due_ts < now
            with st.expander(f"#{t.task_id} · score {t.score:.2f} · {'⚠️ past SLA · ' if late else ''}due {t.due_ts[:16]}", expanded=False):
                st.dataframe(record_view([t.id_a, t.id_b]).rename(columns={0: "a"}), width="stretch")
                payload = json.loads(t.payload or "{}")
                st.caption(f"Rule: {payload.get('rule')}")
                st.json(json.loads(payload.get("sims", "{}")) if isinstance(payload.get("sims"), str) else payload.get("sims", {}))
                comment = st.text_input("Comment", key=f"c{t.task_id}")
                a, b, c = st.columns(3)
                for col, label, dec in ((a, "✅ Match", "MATCH"), (b, "❌ Not a match", "NOT_MATCH"), (c, "⏭ Defer", "DEFER")):
                    if col.button(label, key=f"{dec}{t.task_id}", disabled=not can):
                        decide_pair(store, int(t.task_id), dec, user, comment)
                        st.rerun()
        st.subheader("Bulk actions")
        thr = st.slider("Bulk-decide all open pairs with score ≥", 0.75, 1.0, 0.90, 0.01)
        cand = pairs[pairs.score >= thr]
        st.write(f"{len(cand)} pairs selected")
        if st.button(f"Mark {len(cand)} pairs as MATCH", disabled=not can or cand.empty):
            for tid in cand.task_id:
                decide_pair(store, int(tid), "MATCH", user, f"bulk ≥ {thr}")
            st.rerun()

with tab2:
    big = tasks[tasks.task_type == "OVERSIZED_CLUSTER"]
    if big.empty:
        st.success("No oversized clusters.")
    for t in big.itertuples():
        p = json.loads(t.payload)
        with st.expander(f"Cluster {t.cluster_key} · {p['size']} records"):
            st.dataframe(record_view(p["members"][:12]), width="stretch")
            st.caption("To break the cluster, add cannot-link decisions between records on the 'Manual merge / split' tab.")

with tab3:
    st.write("Force two source records together (**must-link**) or apart (**cannot-link**). Persisted and applied on every run.")
    c1, c2, c3 = st.columns([2, 2, 1])
    ra = c1.text_input("Record A", placeholder="CBS:CB00000012")
    rb = c2.text_input("Record B", placeholder="LOS:LO00000012")
    kind = c3.selectbox("Action", ["MUST_LINK", "CANNOT_LINK"])
    ok = ra in std.index and rb in std.index and ra != rb
    if (ra or rb) and not ok:
        st.warning("Both record IDs must exist in std (format `SYSTEM:id`).")
    if st.button("Save decision", disabled=not (can and ok)):
        force_link(store, domain, ra, rb, kind, user)
        st.success("Saved. Click 'Apply decisions' below to re-cluster.")
    dec = store.query("SELECT id_a, id_b, decision, decided_by, decided_ts FROM steward_decision WHERE domain=? "
                      "ORDER BY decided_ts DESC LIMIT 50", (domain,))
    st.dataframe(dec, hide_index=True, width="stretch")

with tab4:
    st.write("Pin a golden attribute value. A steward override always wins survivorship.")
    gold = current(store.read_table(f"golden_{domain}")) if store.has_table(f"golden_{domain}") else pd.DataFrame()
    if len(gold):
        gid = st.text_input("Golden ID").strip()
        attr = st.selectbox("Attribute", [a["name"] for a in cfg["attributes"]])
        val = st.text_input("Value")
        ok = gid in set(gold.golden_id) and val
        if st.button("Pin value", disabled=not (can and ok)):
            set_override(store, domain, gid, attr, val, user)
            st.success("Saved. Click 'Apply decisions' to rebuild golden records.")
    ov = store.query("SELECT golden_id, attr, value, set_by, set_ts FROM steward_override WHERE domain=?", (domain,))
    if len(ov):
        ov["value"] = ov.apply(lambda r: mask_value(r.value) if r.attr in sens and not (unmask and allowed(role, "unmask")) else r.value, axis=1)
    st.dataframe(ov, hide_index=True, width="stretch")

st.divider()
if st.button("▶ Apply decisions (re-cluster, re-allocate UCICs, rebuild golden records)", type="primary",
             disabled=not allowed(role, "run_jobs") and not can):
    h = jobs.trigger(domain, "recluster")
    st.session_state["steward_job"] = h
    st.info("Re-cluster job started – follow it on the Run Monitor page.")
