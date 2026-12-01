import re
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import allowed, get_store, page, pick_domain, save_draft_button, working_cfg  # noqa: E402
from mdm.core.registry import TRANSFORMS  # noqa: E402
from mdm.standardise import preview  # noqa: E402

user, role = page("Standardisation", "🧹")
domain = pick_domain()
cfg, _ = working_cfg(domain)
store = get_store()

attr = st.selectbox("Attribute", [a["name"] for a in cfg["attributes"]])
a = next(x for x in cfg["attributes"] if x["name"] == attr)

st.subheader("Transform chain")
st.caption("Applied in order. A value that fails validation becomes **NULL** and a DQ flag is set. "
           f"Available: {', '.join(sorted(TRANSFORMS))}")
text = st.text_area("Chain (YAML list)", yaml.safe_dump(a.get("standardise", []), default_flow_style=True).strip(),
                    disabled=not allowed(role, "edit_config"), height=90)
dk = st.multiselect("Derived keys", ["phonetic", "token_sort"], default=[k if isinstance(k, str) else list(k)[0]
                                                                         for k in a.get("derived_keys", [])])
try:
    chain = yaml.safe_load(text) or []
    bad = [t for t in chain if (t if isinstance(t, str) else next(iter(t))) not in TRANSFORMS]
    if bad:
        st.error(f"unknown transform(s): {bad}")
        chain = None
except yaml.YAMLError as e:
    st.error(f"YAML error: {e}")
    chain = None

st.subheader("Live before / after")
samples = []
for s in cfg["source_systems"]:
    try:
        raw = store.read_bronze(s["table"]).head(500)
        from mdm.standardise.engine import raw_series
        col = raw_series(raw, a, s["name"]).dropna().astype(str).unique()[:6]
        samples += list(col)
    except FileNotFoundError:
        pass
extra = st.text_area("Add test values (one per line)", "", height=70)
values = samples + [v for v in extra.splitlines() if v.strip()]
if chain is not None and values:
    trial = {**cfg, "attributes": [{**x, "standardise": chain} if x["name"] == attr else x for x in cfg["attributes"]]}
    out = preview(trial, attr, values)
    out["valid"] = out["after"].notna()
    st.dataframe(out, width="stretch", hide_index=True)

st.subheader("Regex tester")
c1, c2 = st.columns(2)
pat = c1.text_input("Pattern (full match)", "[A-Z]{5}[0-9]{4}[A-Z]")
tests = c2.text_area("Test strings", "ABCDE1234F\nabcde1234f\nABCDE12345", height=90)
try:
    rx = re.compile(pat)
    st.dataframe(pd.DataFrame({"value": tests.splitlines(),
                               "matches": [bool(rx.fullmatch(t)) for t in tests.splitlines()]}),
                 hide_index=True, width="stretch")
except re.error as e:
    st.error(f"bad regex: {e}")

if chain is not None:
    new = {**cfg, "attributes": [{**x, "standardise": chain,
                                  **({"derived_keys": dk} if dk else {})} if x["name"] == attr else x
                                 for x in cfg["attributes"]]}
    if not dk:
        for x in new["attributes"]:
            if x["name"] == attr:
                x.pop("derived_keys", None)
    save_draft_button(domain, new, user, role)
