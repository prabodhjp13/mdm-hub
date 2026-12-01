"""Rule simulation on a sample:  python jobs/run_simulation.py --domain customer_individual --sample 0.05"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mdm.core.config import ConfigStore  # noqa: E402
from mdm.core.store import Store  # noqa: E402
from mdm.pipeline import simulate  # noqa: E402

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--domain", required=True)
    ap.add_argument("--sample", type=float, default=0.05)
    a = ap.parse_args()
    s = Store()
    cfg, _ = ConfigStore(s).working(a.domain)
    r = simulate(cfg, s, a.sample)
    print({k: r[k] for k in ("records", "candidate_pairs", "decisions", "match_rate", "cluster_count", "size_distribution")})
