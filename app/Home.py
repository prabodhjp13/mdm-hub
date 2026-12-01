import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import domains, get_store, page  # noqa: E402
from mdm.io import current  # noqa: E402

user, role = page("MDM Hub", "🏦")
st.caption("Configurable multi-domain Master Data Management · UCIC & golden records")
store = get_store()

cfgs = store.query("SELECT domain, version, status FROM mdm_config WHERE status IN ('ACTIVE','DRAFT','SUBMITTED','APPROVED')")
rows = []
for d in domains():
    act = cfgs[(cfgs.domain == d) & (cfgs.status == "ACTIVE")]
    pending = cfgs[(cfgs.domain == d) & (cfgs.status != "ACTIVE")]
    n_src = n_gold = None
    if store.has_table(f"std_{d}"):
        n_src = len(store.read_table(f"std_{d}"))
    if store.has_table(f"golden_{d}"):
        n_gold = len(current(store.read_table(f"golden_{d}")))
    last = store.query("SELECT MAX(started_ts) t FROM mdm_run_audit WHERE domain=?", (d,)).t[0]
    rows.append({"domain": d, "active_config": f"v{int(act.version.iloc[0])}" if len(act) else "—",
                 "pending_changes": ", ".join(f"v{v} {s}" for v, s in zip(pending.version, pending.status)) or "—",
                 "source_records": n_src, "golden_records": n_gold,
                 "duplicate_rate": f"{1 - n_gold / n_src:.1%}" if n_src and n_gold else "—", "last_run": last or "never"})
st.subheader("Domains")
st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)

c1, c2, c3 = st.columns(3)
open_t = store.query("SELECT COUNT(*) n FROM steward_task WHERE status='OPEN'").n[0]
overdue = store.query("SELECT COUNT(*) n FROM steward_task WHERE status='OPEN' AND due_ts < ?",
                      (pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%S"),)).n[0]
c1.metric("Open steward tasks", int(open_t))
c2.metric("Past SLA", int(overdue))
c3.metric("Runs recorded", int(store.query("SELECT COUNT(DISTINCT run_id) n FROM mdm_run_audit").n[0]))

st.markdown("""
**Flow:** configure (Domains → Standardisation → Blocking → Match Rules → Survivorship) → test on a sample (Simulator)
→ submit / approve (Versioning) → run (Run Monitor) → review grey-zone pairs (Steward Queue) → look up any UCIC (Golden Record Search).
""")
