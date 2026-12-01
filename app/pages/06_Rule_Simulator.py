import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import allowed, cfg_store, get_store, page, pick_domain, unmask_toggle, working_cfg  # noqa: E402
from mdm.core.masking import mask_value  # noqa: E402
from mdm.evaluate import pairwise_metrics  # noqa: E402
from mdm.pipeline import simulate  # noqa: E402

user, role = page("Rule Simulator", "🧪")
domain = pick_domain()
unmask = unmask_toggle(role)
store = get_store()
draft, draft_v = working_cfg(domain)
try:
    active, active_v = cfg_store().get_active(domain)
except LookupError:
    active, active_v = None, None

st.write("Runs stages 1–4 **in memory** on a sample using your DRAFT config. Nothing is written and no IDs are issued.")
c1, c2 = st.columns(2)
frac = c1.slider("Sample %", 1, 100, 5) / 100
compare = c2.checkbox("Compare with ACTIVE config", value=active is not None and draft_v is not None,
                      disabled=active is None)
if st.button("Run simulation", type="primary"):
    with st.spinner("Simulating..."):
        try:
            st.session_state["sim"] = {"draft": simulate(draft, store, frac),
                                       "active": simulate(active, store, frac) if compare and active else None}
        except Exception as e:  # noqa: BLE001
            st.error(str(e))
            st.session_state.pop("sim", None)

sim = st.session_state.get("sim")
if sim:
    d, a = sim["draft"], sim["active"]
    truth_f = store.truth_dir / f"{domain}_truth.csv"
    metrics = {}

    def acc(r):
        if not truth_f.exists():
            return {}
        x = r["clusters"].assign(golden_id=r["clusters"].cluster_key)
        return pairwise_metrics(x, pd.read_csv(truth_f, dtype=str))

    cols = st.columns(5)
    def delta(k, fmt="{:,}"):
        return None if not a else f"{d[k] - a[k]:+,.4g} vs ACTIVE v{active_v}"
    cols[0].metric("Records", f"{d['records']:,}")
    cols[1].metric("Candidate pairs", f"{d['candidate_pairs']:,}", delta("candidate_pairs"))
    cols[2].metric("Clusters", f"{d['cluster_count']:,}", delta("cluster_count"))
    cols[3].metric("Match rate", f"{d['match_rate']:.1%}",
                   None if not a else f"{(d['match_rate'] - a['match_rate']) * 100:+.1f} pts")
    cols[4].metric("Steward pairs", f"{d['decisions'].get('REVIEW', 0):,}",
                   None if not a else f"{d['decisions'].get('REVIEW', 0) - a['decisions'].get('REVIEW', 0):+,}")
    ma, mb = acc(d), (acc(a) if a else {})
    if ma:
        st.write("**Accuracy vs ground truth (synthetic)**")
        st.dataframe(pd.DataFrame({"DRAFT": ma, **({"ACTIVE": mb} if mb else {})}).T, width="stretch")
    st.write("**Cluster-size distribution**")
    dist = pd.DataFrame({"DRAFT": pd.Series(d["size_distribution"])})
    if a:
        dist["ACTIVE"] = pd.Series(a["size_distribution"])
    st.bar_chart(dist.fillna(0))
    st.write("**Decision mix**")
    st.dataframe(pd.DataFrame({"DRAFT": d["decisions"], **({"ACTIVE": a["decisions"]} if a else {})}).fillna(0).astype(int),
                 width="stretch")
    cs = d["cluster_stats"]
    if cs["edges_refused_conflict"] or cs["oversized_clusters"]:
        st.warning(f"{cs['edges_refused_conflict']} edges refused (conflicting strong IDs / cannot-link); "
                   f"{cs['oversized_clusters']} oversized clusters.")

    st.subheader("Sample pairs with explanations")
    pairs = d["pairs"]
    if len(pairs):
        dec = st.multiselect("Decision", sorted(pairs.decision.unique()), default=["REVIEW"] if "REVIEW" in set(pairs.decision) else None)
        view = pairs[pairs.decision.isin(dec)] if dec else pairs
        pick = view.sample(min(6, len(view)), random_state=1) if len(view) else view
        for r in pick.itertuples():
            with st.expander(f"{r.decision} · {r.score:.2f} · {r.rule_id} · {r.id_a}  ↔  {r.id_b}"):
                rec = d["std"][d["std"].rid.isin([r.id_a, r.id_b])].drop(columns=["dq_flags"]).set_index("rid").T
                rec = rec[~rec.index.str.endswith("_raw")]
                sens = {x["name"] for x in draft["attributes"] if x.get("sensitive")}
                if not (unmask and allowed(role, "unmask")):
                    rec = rec.apply(lambda row: row.map(mask_value) if row.name in sens else row, axis=1)
                st.dataframe(rec.astype(str), width="stretch")
                st.json({"similarities": json.loads(r.sims), "explanation": json.loads(r.explanation)})
