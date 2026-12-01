import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from components.common import allowed, get_store, page, pick_domain, save_draft_button, working_cfg  # noqa: E402
from mdm.blocking import block_stats, build_block_index  # noqa: E402
from mdm.core.config import attr_names  # noqa: E402
from mdm.standardise import standardise_domain  # noqa: E402

user, role = page("Blocking", "🧱")
domain = pick_domain()
cfg, _ = working_cfg(domain)
store = get_store()
ro = not allowed(role, "edit_config")

st.write("Records are compared only if they share **at least one** blocking key (OR semantics); candidate pairs are "
         "de-duplicated. Use `<derived_key>_firstN` for a prefix, e.g. `full_name_phon_first3`.")
st.caption("Available: " + ", ".join(sorted(attr_names(cfg))))
keys_text = st.text_area("Blocking keys – one per line, components comma-separated",
                         "\n".join(", ".join(k) for k in cfg["blocking"]["keys"]), height=170, disabled=ro)
max_block = st.number_input("max_block_size (guard)", 2, 1_000_000, cfg["blocking"].get("max_block_size", 1000),
                            disabled=ro)
new = copy.deepcopy(cfg)
new["blocking"]["keys"] = [[c.strip() for c in ln.split(",") if c.strip()] for ln in keys_text.splitlines() if ln.strip()]
new["blocking"]["max_block_size"] = int(max_block)

st.subheader("Estimate")
frac = st.slider("Sample fraction", 0.01, 1.0, 0.25, 0.01)
if st.button("Estimate pairs", type="primary"):
    try:
        std = standardise_domain(new, store, frac)
        idx = build_block_index(std, new)
        stats = block_stats(idx, int(max_block))
        st.session_state["blk"] = (len(std), stats, frac, new["blocking"]["keys"])
    except Exception as e:  # noqa: BLE001
        st.error(str(e))
if "blk" in st.session_state:
    n, stats, f, keys = st.session_state["blk"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Records sampled", f"{n:,}")
    c2.metric("Candidate pairs (sample)", f"{stats['estimated_pairs']:,}")
    c3.metric("≈ full-volume pairs", f"{int(stats['estimated_pairs'] / (f * f)):,}",
              help="Pairs grow ~quadratically with volume, so this scales the sample by 1/f². Rough guide only.")
    c4.metric("Oversized blocks", stats["oversized_blocks"])
    left, right = st.columns(2)
    left.write("**Block-size histogram**")
    left.bar_chart(pd.Series(stats["histogram"]))
    right.write("**Pairs contributed per key**")
    right.bar_chart(pd.Series({", ".join(keys[k]): v for k, v in stats["per_key"].items() if k < len(keys)}))
    if stats["oversized_blocks"]:
        st.warning(f"{stats['oversized_blocks']} blocks ({stats.get('oversized_records', 0):,} records) exceed "
                   f"max_block_size and are skipped. Largest: " +
                   ", ".join(f"key {w['key_no'] + 1}: {w['size']}" for w in stats["worst"]) +
                   ". Shared agent/branch numbers cause this – add a more selective key or accept the skip.")
    if stats["estimated_pairs"] > 5 * n * 20:
        st.warning("High pair-to-record ratio – check for low-selectivity keys (skew).")
save_draft_button(domain, new, user, role)
