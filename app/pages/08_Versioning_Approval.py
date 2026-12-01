import difflib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import streamlit as st  # noqa: E402

from components.common import allowed, cfg_store, page, pick_domain  # noqa: E402
from mdm.core.config import dump_yaml  # noqa: E402

user, role = page("Versioning & Approval", "✅")
domain = pick_domain()
cs = cfg_store()
vers = cs.versions(domain)
st.write("Lifecycle: **DRAFT → SUBMITTED → APPROVED → ACTIVE → RETIRED**. The maker cannot approve their own change. "
         "Pipelines run only the ACTIVE version; every run records the version it used.")
st.dataframe(vers, hide_index=True, width="stretch")
if vers.empty:
    st.stop()

nums = vers.version.tolist()
c1, c2 = st.columns(2)
a = c1.selectbox("Compare", nums, index=min(1, len(nums) - 1))
b = c2.selectbox("with", nums, index=0)
diff = list(difflib.unified_diff(dump_yaml(cs.get(domain, a)).splitlines(), dump_yaml(cs.get(domain, b)).splitlines(),
                                 f"v{a}", f"v{b}", lineterm="", n=2))
st.code("\n".join(diff) if diff else "(identical)", language="diff")

st.subheader("Actions")
sel = st.selectbox("Version", nums, key="act_v")
row = vers[vers.version == sel].iloc[0]
st.write(f"v{sel} is **{row.status}** · maker `{row.maker}`" + (f" · checker `{row.checker}`" if row.checker else ""))


def act(fn, label):
    try:
        fn(domain, int(sel), user)
        st.success(label)
        st.rerun()
    except (PermissionError, ValueError, KeyError) as e:
        st.error(str(e))


b1, b2, b3, b4 = st.columns(4)
if b1.button("Submit for approval", disabled=row.status != "DRAFT" or not allowed(role, "edit_config")):
    act(cs.submit, "Submitted")
if b2.button("Approve", disabled=row.status != "SUBMITTED" or not allowed(role, "approve_config")):
    act(cs.approve, "Approved")
if b3.button("Reject → DRAFT", disabled=row.status != "SUBMITTED" or not allowed(role, "approve_config")):
    act(cs.reject, "Returned to maker")
if b4.button("Activate" if row.status == "APPROVED" else "Roll back to this",
             disabled=row.status not in ("APPROVED", "RETIRED") or not (allowed(role, "approve_config") or allowed(role, "edit_config"))):
    act(cs.activate, "Activated")
st.caption("Submit: MDM_ADMIN (maker) · Approve/Reject: MDM_APPROVER (≠ maker) · Activate/roll back: MDM_APPROVER or MDM_ADMIN. "
           "Activating a changed config does not re-run anything – trigger a full run from Run Monitor "
           "(the run produces an impact report: merges, splits, changed attributes).")

st.subheader("Audit trail")
st.dataframe(cs.s.query("SELECT ts, user, action, detail FROM audit_log WHERE domain=? AND action LIKE 'CONFIG_%' "
                        "ORDER BY ts DESC LIMIT 100", (domain,)), hide_index=True, width="stretch")
