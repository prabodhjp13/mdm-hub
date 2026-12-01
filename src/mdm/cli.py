"""python -m mdm.cli <command>   (init | validate | run | estimate | evaluate | lookup)"""
from __future__ import annotations

import argparse
import json
import os
import sys

from mdm.core.config import ConfigStore, list_domain_files, load_domain_file, validate_config
from mdm.core.store import Store


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="mdm")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="register config/domains/*.yaml as ACTIVE v1")
    sub.add_parser("validate", help="validate every domain YAML")
    r = sub.add_parser("run")
    r.add_argument("--domain", required=True)
    r.add_argument("--mode", choices=["full", "incremental", "recluster"], default="full")
    r.add_argument("--config-version", type=int)
    r.add_argument("--sample", type=float)
    r.add_argument("--engine", choices=["pandas", "spark"], default=os.environ.get("MDM_ENGINE", "pandas"))
    e = sub.add_parser("estimate")
    e.add_argument("--domain", required=True)
    ev = sub.add_parser("evaluate")
    ev.add_argument("--domain", required=True)
    lk = sub.add_parser("lookup")
    lk.add_argument("--domain", default="customer_individual")
    lk.add_argument("id")
    a = ap.parse_args(argv)
    store = Store()

    if a.cmd == "init":
        done = ConfigStore(store).bootstrap_from_files()
        print("registered:", ", ".join(done) or "(nothing new)")
    elif a.cmd == "validate":
        bad = 0
        for d in list_domain_files():
            errs = validate_config(load_domain_file(d))
            print(f"{'OK  ' if not errs else 'FAIL'} {d}")
            for x in errs:
                print("     -", x)
            bad += bool(errs)
        return 1 if bad else 0
    elif a.cmd == "run":
        if a.engine == "spark":
            from mdm.spark.pipeline import run_domain_spark as run_domain
        else:
            from mdm.pipeline import run_domain
        out = run_domain(a.domain, a.mode, store, a.config_version, sample=a.sample)
        print(json.dumps(out, indent=2, default=str))
    elif a.cmd == "estimate":
        from mdm.core.config import ConfigStore as CS
        from mdm.pipeline import estimate
        cfg, _ = CS(store).get_active(a.domain)
        print(json.dumps(estimate(store, cfg), indent=2))
    elif a.cmd == "evaluate":
        import pandas as pd
        from mdm.evaluate import pairwise_metrics
        from mdm.io import current
        truth = pd.read_csv(store.truth_dir / f"{a.domain}_truth.csv", dtype=str)
        print(json.dumps(pairwise_metrics(current(store.read_table(f"xref_{a.domain}")), truth), indent=2))
    elif a.cmd == "lookup":
        from mdm.api.service import lookup_golden
        print(json.dumps(lookup_golden(store, a.domain, a.id), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
