#!/usr/bin/env python3
"""Trigger PL_Retail_EndToEnd in Azure Data Factory now, wait, and record the result.

The pipeline also runs on its own every day (trigger TR_Daily_0200_UTC); this script is
for on-demand runs and evidence. It starts the Python pipeline job in Azure, waits for it,
and loads the warehouse when curated changed.

    python scripts/run_adf_pipeline.py                         # normal run
    python scripts/run_adf_pipeline.py --force-warehouse-load  # reload SQL even if curated is unchanged
    python scripts/run_adf_pipeline.py --simulate-failure      # handled-failure demo (FR-13)
    python scripts/run_adf_pipeline.py --runs 3                # consecutive-run evidence (K1)

Every run is appended to reports/adf/adf_run_history.csv; the authoritative history is the
Data Factory Monitor view (Azure portal > adf-depi-retail-2026 > Monitor > Pipeline runs).
"""
import argparse
import csv
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_json  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RG, ADF, PIPELINE = "rg-depi-retail-dev", "adf-depi-retail-2026", "PL_Retail_EndToEnd"


def run_once(simulate_failure: bool, run_spark: bool, force_load: bool = False) -> dict:
    params = json.dumps({"simulate_failure": str(simulate_failure).lower(), "run_spark": str(run_spark).lower(),
                         "force_warehouse_load": str(force_load).lower()})
    run_id = az_json(["datafactory", "pipeline", "create-run", "-g", RG, "--factory-name", ADF, "-n", PIPELINE,
                      "--parameters", params, "--query", "runId"])
    print(f"run {run_id} started (simulate_failure={simulate_failure}, run_spark={run_spark})", flush=True)
    while True:
        run = az_json(["datafactory", "pipeline-run", "show", "-g", RG, "--factory-name", ADF, "--run-id", run_id])
        if run["status"] in ("Succeeded", "Failed", "Cancelled"):
            break
        time.sleep(15)
    now = datetime.now(timezone.utc)
    acts = az_json(["datafactory", "activity-run", "query-by-pipeline-run", "-g", RG, "--factory-name", ADF,
                    "--run-id", run_id, "--last-updated-after", (now - timedelta(days=1)).isoformat(),
                    "--last-updated-before", (now + timedelta(hours=1)).isoformat()])["value"]
    for a in sorted(acts, key=lambda x: x["activityRunStart"] or ""):
        err = (a.get("error") or {}).get("message") or ""
        print(f"   {a['activityName']:<34} {a['status']:<10} {round((a.get('durationInMs') or 0) / 1000):>4}s  {err[:120]}")
    record = {"run_id": run_id, "status": run["status"], "start_utc": run["runStart"], "end_utc": run["runEnd"],
              "duration_s": round((run.get("durationInMs") or 0) / 1000), "simulate_failure": simulate_failure,
              "run_spark": run_spark, "message": (run.get("message") or "")[:300]}
    out = ROOT / "reports" / "adf" / "adf_run_history.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    new = not out.exists()
    with out.open("a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(record))
        if new:
            w.writeheader()
        w.writerow(record)
    print(f"=> {run['status']} in {record['duration_s']}s {record['message'][:160]}")
    return record


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--simulate-failure", action="store_true")
    ap.add_argument("--run-spark", action="store_true")
    ap.add_argument("--force-warehouse-load", action="store_true")
    a = ap.parse_args()
    results = [run_once(a.simulate_failure, a.run_spark, a.force_warehouse_load) for _ in range(a.runs)]
    expected = "Failed" if a.simulate_failure else "Succeeded"
    return 0 if all(r["status"] == expected for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
