#!/usr/bin/env python3
"""Run NB_01 -> NB_02 -> NB_03 once as a Databricks job (dev/test helper).

Usage: run_databricks_job.py [serverless|<cluster_id>] [run_id] [simulate_failure]
"serverless" (default) omits the cluster so the tasks run on serverless jobs compute.

Production orchestration is the Data Factory pipeline (adf/); this helper exists to test the
notebooks directly and prints each task's result or error.
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from dbx import Databricks  # noqa: E402


def main(cluster_id: str = "serverless", run_id: str = "dbx-manual", simulate_failure: str = "false") -> int:
    d = Databricks()
    params = {"storage_account": "depiretaildata2026", "run_id": run_id}
    tasks, prev = [], None
    for nb in ["NB_01_RawToProcessed", "NB_02_QualityAndCurated", "NB_03_ValidateAndReconcile"]:
        p = dict(params, simulate_failure=simulate_failure) if nb.startswith("NB_01") else params
        t = {"task_key": nb, "notebook_task": {"notebook_path": f"/Shared/depi/{nb}", "base_parameters": p}}
        if cluster_id != "serverless":
            t["existing_cluster_id"] = cluster_id
        if prev:
            t["depends_on"] = [{"task_key": prev}]
        tasks.append(t)
        prev = nb
    run = d.call("POST", "/api/2.1/jobs/runs/submit", {"run_name": f"depi-{run_id}", "tasks": tasks})
    rid = run["run_id"]
    print(f"submitted run {rid}")
    last = None
    while True:
        info = d.call("GET", f"/api/2.1/jobs/runs/get?run_id={rid}")
        state = info["state"]
        line = " | ".join(f"{t['task_key'][:5]}:{t['state'].get('result_state', t['state']['life_cycle_state'])}"
                          for t in info.get("tasks", []))
        if line != last:
            print(time.strftime("%H:%M:%S"), line, flush=True)
            last = line
        if state["life_cycle_state"] in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        time.sleep(20)
    for t in info.get("tasks", []):
        out = d.call("GET", f"/api/2.1/jobs/runs/get-output?run_id={t['run_id']}")
        print(f"--- {t['task_key']}: {t['state'].get('result_state')}")
        if out.get("notebook_output", {}).get("result"):
            print("   result:", out["notebook_output"]["result"])
        if out.get("error"):
            print("   error:", out["error"][:1500])
            print("   trace:", (out.get("error_trace") or "")[-2500:])
    return 0 if state.get("result_state") == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
