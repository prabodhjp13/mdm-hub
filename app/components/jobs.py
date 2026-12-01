"""Trigger heavy jobs outside Streamlit and poll for status.

MDM_JOB_BACKEND=local       spawn `python jobs/run_*.py` as a detached subprocess (default)
MDM_JOB_BACKEND=databricks  Databricks Jobs API run-now (needs DATABRICKS_HOST, DATABRICKS_TOKEN, MDM_DBX_JOB_ID).
                            Written against the public 2.1 API but NOT exercised in this build – verify on a workspace.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LOG_DIR = Path(os.environ.get("MDM_DATA") or ROOT / "data") / "joblogs"


def trigger(domain: str, mode: str = "full", config_version: int | None = None) -> dict:
    backend = os.environ.get("MDM_JOB_BACKEND", "local")
    if backend == "databricks":
        params = ["--domain", domain, "--mode", mode] + (["--config-version", str(config_version)] if config_version else [])
        body = json.dumps({"job_id": int(os.environ["MDM_DBX_JOB_ID"]), "python_params": params}).encode()
        req = urllib.request.Request(f"{os.environ['DATABRICKS_HOST']}/api/2.1/jobs/run-now", body,
                                     {"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}",
                                      "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310
            return {"backend": backend, "run": json.load(r)["run_id"]}
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    script = {"full": "run_full.py", "recluster": "run_full.py", "incremental": "run_incremental.py"}[mode]
    args = [sys.executable, str(ROOT / "jobs" / script), "--domain", domain]
    if mode in ("full", "recluster"):
        args += ["--mode", mode] + (["--config-version", str(config_version)] if config_version else [])
    log = LOG_DIR / f"{domain}_{mode}_{os.getpid()}_{len(list(LOG_DIR.glob('*.log')))}.log"
    with open(log, "w") as f:
        p = subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT, cwd=ROOT, env=os.environ.copy())  # noqa: S603
    return {"backend": "local", "pid": p.pid, "log": str(log)}


def status(handle: dict) -> dict:
    if handle["backend"] == "databricks":
        req = urllib.request.Request(f"{os.environ['DATABRICKS_HOST']}/api/2.1/jobs/runs/get?run_id={handle['run']}",
                                     headers={"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}"})
        with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310
            st = json.load(r)["state"]
        return {"running": st["life_cycle_state"] not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"),
                "state": st.get("result_state") or st["life_cycle_state"], "tail": ""}
    log = Path(handle["log"])
    tail = "\n".join(log.read_text(errors="replace").splitlines()[-15:]) if log.exists() else ""
    running = _alive(handle["pid"])
    ok = (not running) and "Traceback" not in tail
    return {"running": running, "state": "RUNNING" if running else ("SUCCESS" if ok else "FAILED"), "tail": tail}


def _alive(pid: int) -> bool:
    try:
        if os.name == "nt":
            out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True).stdout  # noqa: S603,S607
            return str(pid) in out
        os.kill(pid, 0)
        return True
    except OSError:
        return False
