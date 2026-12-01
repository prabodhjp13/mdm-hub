import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import get_store, page, pick_domain, unmask_toggle, allowed, working_cfg  # noqa: E402
from mdm.core.masking import mask_value  # noqa: E402
from mdm.standardise.engine import standardise_frame  # noqa: E402

user, role = page("Data Profiling", "📊")
domain = pick_domain()
cfg, _ = working_cfg(domain)
unmask = unmask_toggle(role)
store = get_store()
limit = st.sidebar.number_input("Sample rows per source", 1_000, 100_000, 20_000, 1_000)


def pattern(v: str) -> str:
    return re.sub(r"[0-9]", "9", re.sub(r"[A-Za-z]", "A", v))[:30]


sources = [s["name"] for s in cfg["source_systems"]]
src_name = st.selectbox("Source", ["(all)"] + sources)
attr = st.selectbox("Attribute detail", [a["name"] for a in cfg["attributes"]])
sensitive = {a["name"] for a in cfg["attributes"] if a.get("sensitive")}
hide = attr in sensitive and not (unmask and allowed(role, "unmask"))

summary, std_all = [], []
for s in cfg["source_systems"]:
    if src_name not in ("(all)", s["name"]):
        continue
    try:
        raw = store.read_bronze(s["table"]).head(limit)
    except FileNotFoundError:
        st.warning(f"bronze table missing for {s['name']}: {s['table']}")
        continue
    std = standardise_frame(cfg, s, raw)
    std_all.append(std)
    n = len(std)
    for a in cfg["attributes"]:
        raw_col = std.get(f"{a['name']}_raw")
        v = std[a["name"]]
        populated = (v.notna()).sum()
        invalid = std.dq_flags.map(lambda f, k=f"invalid_{a['name']}": k in f).sum()
        summary.append({"source": s["name"], "attribute": a["name"], "rows": n,
                        "null_%": round(100 * (1 - (populated + invalid) / n), 1) if n else None,
                        "invalid_%": round(100 * invalid / n, 1) if n else None,
                        "distinct_%": round(100 * v.nunique() / max(populated, 1), 1)})
st.subheader("Completeness / validity")
st.dataframe(pd.DataFrame(summary), width="stretch", hide_index=True)

if std_all:
    std = pd.concat(std_all)
    st.subheader(f"`{attr}` detail")
    c1, c2 = st.columns(2)
    vals = std[attr].dropna().astype(str)
    top = vals.value_counts().head(15).rename_axis("value").reset_index(name="count")
    if hide:
        top["value"] = top["value"].map(mask_value)
        st.caption("Sensitive attribute – values masked.")
    c1.write("**Top values** (a very frequent value is a candidate for the block-size guard)")
    c1.dataframe(top, hide_index=True, width="stretch")
    raws = std.get(f"{attr}_raw")
    if raws is not None:
        pats = raws.dropna().astype(str).map(pattern).value_counts().head(15).rename_axis("pattern").reset_index(name="count")
        c2.write("**Raw pattern frequency** (A = letter, 9 = digit)")
        c2.dataframe(pats, hide_index=True, width="stretch")
    else:
        c2.caption("Raw values are not retained for sensitive attributes.")
    st.write("**DQ score distribution**")
    st.bar_chart(std.dq_score.round(1).value_counts().sort_index())
