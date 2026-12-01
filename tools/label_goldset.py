"""Build a labelled gold set of record pairs for precision/recall measurement.

    python tools/label_goldset.py --domain customer_individual --n 5000

With synthetic data the labels come from ground truth. For real data the same file format
(`id_a,id_b,label`) is produced from steward decisions (`--from-steward`), to be extended by manual labelling.
Evaluate any run against it with `python -m mdm.cli evaluate` (full truth) or `mdm.evaluate.pairwise_metrics`.
"""
import argparse
import random
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mdm.core.store import Store  # noqa: E402

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--domain", default="customer_individual")
    ap.add_argument("--n", type=int, default=5000)
    ap.add_argument("--from-steward", action="store_true")
    a = ap.parse_args()
    s = Store()
    out = s.truth_dir / f"{a.domain}_goldset.csv"
    if a.from_steward:
        d = s.query("SELECT id_a, id_b, decision FROM steward_decision WHERE domain=?", (a.domain,))
        d["label"] = (d.decision == "MUST_LINK").astype(int)
        d[["id_a", "id_b", "label"]].to_csv(out, index=False)
    else:
        t = pd.read_csv(s.truth_dir / f"{a.domain}_truth.csv", dtype=str)
        r = random.Random(1)
        groups = t.groupby("true_id").rid.apply(list)
        multi = [g for g in groups if len(g) > 1]
        rows = []
        for _ in range(a.n // 2):                       # positives
            x, y = sorted(r.sample(r.choice(multi), 2))
            rows.append((x, y, 1))
        allr = t.rid.tolist()
        truth = dict(zip(t.rid, t.true_id))
        while len(rows) < a.n:                          # negatives
            x, y = sorted(r.sample(allr, 2))
            if truth[x] != truth[y]:
                rows.append((x, y, 0))
        pd.DataFrame(rows, columns=["id_a", "id_b", "label"]).to_csv(out, index=False)
    print(f"wrote {out}")
