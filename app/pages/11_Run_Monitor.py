import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components import jobs  # noqa: E402
from components.common import allowed, cfg_store, get_store, page, pick_domain  # noqa: E402
from mdm.evaluate import operational_kpis  # noqa: E402
from mdm.io import current  # noqa: E402

user, role = page("Run Monitor & KPIs", "📈")
domain = pick_domain()
store = get_store()

st.subheader("Trigger a run")
st.caption("Heavy work runs outside Streamlit (local subprocess here; Databricks Jobs API when "
           "MDM_JOB_BACKEND=databricks) – this page only triggers and polls.")
c1, c2, c3 = st.columns([1, 1, 1])
mode = c1.selectbox("Mode", ["full", "incremental", "recluster"],
                    help="full = rebuild with impact report · incremental = delta only · recluster = re-apply steward decisions")
versions = cfg_store().versions(domain)
active = versions[versions.status == "ACTIVE"]
c2.write(f"ACTIVE config: **v{int(active.version.iloc[0])}**" if len(active) else "No ACTIVE config")
if c3.button("▶ Start", type="primary", disabled=not allowed(role, "run_jobs") or active.empty):
    st.session_state["job"] = jobs.trigger(domain, mode)
    store.audit(user, f"TRIGGER_{mode.upper()}", domain, "")
if not allowed(role, "run_jobs"):
    st.caption("Starting runs needs MDM_ADMIN.")

h = st.session_state.get("job")
if h:
    s = jobs.status(h)
    st.write(f"Job status: **{s['state']}**")
    if s["tail"]:
        st.code(s["tail"])
    if s["running"]:
        time.sleep(2)
        st.rerun()

st.subheader("Runs")
audit = store.query("SELECT run_id, stage, status, rows_in, rows_out, seconds, config_version, started_ts, detail "
                    "FROM mdm_run_audit WHERE domain=? ORDER BY started_ts DESC LIMIT 400", (domain,))
if audit.empty:
    st.info("No runs yet.")
    st.stop()
runs = audit.groupby("run_id").agg(started=("started_ts", "min"), seconds=("seconds", "sum"),
                                   stages=("stage", "count"), failed=("status", lambda s: (s != "OK").sum()),
                                   config_version=("config_version", "first")).sort_values("started", ascending=False)
st.dataframe(runs.reset_index(), hide_index=True, width="stretch")
rid = st.selectbox("Stage timings for run", runs.index.tolist())
st.dataframe(audit[audit.run_id == rid].drop(columns=["run_id"]).iloc[::-1], hide_index=True, width="stretch")
st.bar_chart(audit[audit.run_id == rid].set_index("stage").seconds)
imp = list(store.warehouse_dir.glob(f"impact_{domain}_{rid}.json"))
if imp:
    st.subheader("Impact report (vs previous state)")
    st.json(json.loads(imp[0].read_text()))

st.subheader("KPIs")
if store.has_table(f"golden_{domain}"):
    std = store.read_table(f"std_{domain}")
    xref = current(store.read_table(f"xref_{domain}"))
    k = operational_kpis(std, xref, None)
    pairs = store.read_table(f"match_pair_{domain}")
    k["steward_backlog"] = int(store.query("SELECT COUNT(*) n FROM steward_task WHERE domain=? AND status='OPEN'",
                                           (domain,)).n[0])
    k["merge_events"] = int(store.query("SELECT COUNT(*) n FROM golden_id_lineage WHERE domain=? AND action='MERGE'",
                                        (domain,)).n[0])
    k["split_events"] = int(store.query("SELECT COUNT(*) n FROM golden_id_lineage WHERE domain=? AND action='SPLIT'",
                                        (domain,)).n[0])
    cols = st.columns(4)
    cols[0].metric("Source records", f"{k['source_records']:,}")
    cols[1].metric("Golden records", f"{k['golden_records']:,}")
    cols[2].metric("Duplicate rate", f"{k['duplicate_rate']:.1%}")
    cols[3].metric("UCIC coverage", f"{k['ucic_coverage']:.1%}")
    cols = st.columns(4)
    cols[0].metric("Avg DQ score", f"{k['avg_dq_score']:.2f}")
    cols[1].metric("Steward backlog", k["steward_backlog"])
    cols[2].metric("Merges (all time)", k["merge_events"])
    cols[3].metric("Splits (all time)", k["split_events"])
    if len(pairs):
        st.write("**Pair decisions**")
        st.bar_chart(pairs.decision.value_counts())
    st.write("**DQ score trend by run**")
    q = audit[audit.stage == "standardise"].copy()
    q["avg_dq_score"] = q.detail.map(lambda d: json.loads(d).get("avg_dq_score") if d else None)
    if q.avg_dq_score.notna().any():
        st.line_chart(q.set_index("started_ts").avg_dq_score.dropna())
    truth = store.truth_dir / f"{domain}_truth.csv"
    if truth.exists():
        from mdm.evaluate import pairwise_metrics
        st.write("**Accuracy vs ground truth** (synthetic data)")
        st.dataframe(pd.DataFrame([pairwise_metrics(xref, pd.read_csv(truth, dtype=str))]), hide_index=True)
