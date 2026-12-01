"""Job entrypoint (spark-submit / Databricks job / local):  python jobs/run_full.py --domain customer_individual"""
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
    ap.add_argument("--config-version", type=int)
    ap.add_argument("--mode", default="full", choices=["full", "recluster"])
    a = ap.parse_args()
    if ENGINE == "spark":
        from mdm.spark.pipeline import run_domain_spark as run_domain  # noqa: E402
    print(json.dumps(run_domain(a.domain, a.mode, Store(), a.config_version), indent=2, default=str))
