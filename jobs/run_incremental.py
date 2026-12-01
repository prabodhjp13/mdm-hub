"""Daily delta:  python jobs/run_incremental.py --domain customer_individual"""
import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mdm.core.store import Store  # noqa: E402
from mdm.pipeline import run_domain  # noqa: E402

ENGINE = os.environ.get("MDM_ENGINE", "pandas")  # pandas | spark

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--domain", required=True)
    a = ap.parse_args()
    if ENGINE == "spark":
        from mdm.spark.pipeline import run_domain_spark as run_domain  # noqa: E402
    print(json.dumps(run_domain(a.domain, "incremental", Store()), indent=2, default=str))
