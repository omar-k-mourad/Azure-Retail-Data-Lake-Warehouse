#!/usr/bin/env python3
"""End-to-end orchestrator with run monitoring and failure alerts.

Runs the source-to-lake part of the platform from the team PC; the lake-to-warehouse
part is orchestrated in Azure by Data Factory (adf/pipeline/PL_Retail_EndToEnd.json).
Each cycle runs:

  1. pipeline        RAW -> PROCESSED -> CURATED (+ DQ, quarantine, reconciliation, drift)
  2. tests           pytest suite (blocks cloud publication on failure)
  3. sync            upload to ADLS Gen2 (gated by the run manifest)
  4. validate_azure  re-download curated from ADLS and validate grain / PK / FK
  5. analytics       analytical SQL suite + timings directly over ADLS

Every step is timed and logged. A failed step stops the cycle, raises an alert
(alert JSON locally + in the audit container, Windows notification, optional
webhook via ALERT_WEBHOOK_URL) and the orchestrator exits non-zero.

    python scripts/orchestrate.py                       # one cycle, full cloud path
    python scripts/orchestrate.py --runs 3 --force      # consecutive-run evidence
    python scripts/orchestrate.py --local-only          # no Azure steps
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import urllib.request
import uuid

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_executable, run_az  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
LOG_DIR = ROOT / "reports" / "orchestration"


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def steps(args) -> list[tuple[str, list[str]]]:
    pipeline = [PY, "-m", "retail_dwh.cli", "run", "--archive", args.archive,
                "--output", args.lake, "--format", "parquet"]
    if args.force:
        pipeline.append("--force")
    plan = [("pipeline", pipeline), ("tests", [PY, "-m", "pytest", "-q", "-p", "no:cacheprovider"])]
    if not args.local_only:
        plan += [
            ("sync", ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                      str(ROOT / "azure" / "sync_lake_to_adls.ps1"),
                      "-StorageAccount", args.storage_account, "-OutputPath", args.lake]),
            ("validate_azure", [PY, str(ROOT / "scripts" / "validate_azure_curated.py"),
                                "--storage-account", args.storage_account]),
            ("analytics", [PY, str(ROOT / "scripts" / "run_analytics.py"), "--source", "azure",
                           "--storage-account", args.storage_account]),
        ]
    else:
        plan.append(("analytics", [PY, str(ROOT / "scripts" / "run_analytics.py"), "--source", "local"]))
    return plan


def notify(title: str, message: str) -> None:
    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:  # Teams / Slack / Discord incoming webhook (team-owned)
        try:
            body = json.dumps({"text": f"{title}\n{message}", "content": f"{title}\n{message}"}).encode()
            urllib.request.urlopen(urllib.request.Request(
                webhook, data=body, headers={"Content-Type": "application/json"}), timeout=10)
        except Exception as exc:  # alerting must never mask the original failure
            print(f"  (webhook alert failed: {exc})")
    if platform.system() == "Windows":
        ps = (
            "Add-Type -AssemblyName System.Windows.Forms;"
            "$n=New-Object System.Windows.Forms.NotifyIcon;"
            "$n.Icon=[System.Drawing.SystemIcons]::Warning;$n.Visible=$true;"
            f"$n.ShowBalloonTip(10000,'{title[:60]}','{message[:200].replace(chr(39), '')}','Error');"
            "Start-Sleep 5;$n.Dispose()"
        )
        subprocess.Popen(["powershell", "-NoProfile", "-Command", ps],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def upload_audit(path: Path, blob: str, account: str) -> None:
    try:
        run_az(["storage", "blob", "upload", "--account-name", account, "--container-name", "audit",
                "--name", blob, "--file", str(path), "--overwrite", "true", "--auth-mode", "login",
                "--output", "none"], retries=2)
    except Exception as exc:
        print(f"  (audit upload of {blob} failed: {exc})")


def run_cycle(args, cycle: int) -> dict:
    orch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
    cycle_dir = LOG_DIR / orch_id
    cycle_dir.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    if not args.local_only:
        env["PATH"] = str(Path(az_executable()).parent) + os.pathsep + env["PATH"]
    record = {"orchestration_id": orch_id, "cycle": cycle, "started_at_utc": now(),
              "mode": "local" if args.local_only else "azure", "steps": []}
    print(f"\n=== Cycle {cycle} [{orch_id}] ===")
    status = "SUCCEEDED"
    for name, command in steps(args):
        start = time.perf_counter()
        log_file = cycle_dir / f"{name}.log"
        with log_file.open("w", encoding="utf-8") as log:
            proc = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        step = {"step": name, "exit_code": proc.returncode,
                "status": "SUCCEEDED" if proc.returncode == 0 else "FAILED",
                "duration_seconds": round(time.perf_counter() - start, 2), "log": log_file.relative_to(ROOT).as_posix()}
        if name == "pipeline":
            manifest_path = Path(args.lake) / "run_manifest.json"
            if manifest_path.exists():
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                step.update(pipeline_run_id=manifest.get("run_id"), pipeline_status=manifest.get("status"),
                            drift_alerts=manifest.get("drift_alerts", []),
                            curated_content_sha256=manifest.get("curated_content_sha256") or None)
        record["steps"].append(step)
        print(f"  {name:<15} {step['status']:<9} {step['duration_seconds']:>7.2f}s  "
              f"{step.get('pipeline_status', '')}")
        if proc.returncode != 0:
            status = "FAILED"
            tail = log_file.read_text(encoding="utf-8", errors="replace").strip().splitlines()[-15:]
            record["failed_step"] = name
            record["failure_tail"] = tail
            break
    record["status"] = status
    record["completed_at_utc"] = now()
    record["duration_seconds"] = round(sum(s["duration_seconds"] for s in record["steps"]), 2)
    (cycle_dir / "orchestration_run.json").write_text(json.dumps(record, indent=2), encoding="utf-8")

    history_row = {k: record.get(k) for k in ("orchestration_id", "cycle", "mode", "started_at_utc",
                                              "completed_at_utc", "duration_seconds", "status", "failed_step")}
    history_row["pipeline_run_id"] = record["steps"][0].get("pipeline_run_id")
    history_row["pipeline_status"] = record["steps"][0].get("pipeline_status")
    history_row["steps"] = ";".join(f"{s['step']}={s['status']}" for s in record["steps"])
    history_path = LOG_DIR / "orchestration_history.csv"
    pd.DataFrame([history_row]).to_csv(history_path, mode="a", header=not history_path.exists(), index=False)

    if status == "FAILED":
        alert = {"severity": "ERROR", "orchestration_id": orch_id, "failed_step": record["failed_step"],
                 "raised_at_utc": now(), "failure_tail": record["failure_tail"]}
        alert_path = LOG_DIR / "alerts" / f"ALERT_{orch_id}.json"
        alert_path.parent.mkdir(parents=True, exist_ok=True)
        alert_path.write_text(json.dumps(alert, indent=2), encoding="utf-8")
        notify("DEPI pipeline FAILED", f"step '{record['failed_step']}' failed in {orch_id}")
        print(f"  ALERT raised: {alert_path.relative_to(ROOT)}")
        if not args.local_only:
            upload_audit(alert_path, f"alerts/{alert_path.name}", args.storage_account)
    if not args.local_only:
        upload_audit(cycle_dir / "orchestration_run.json", f"orchestration/{orch_id}/orchestration_run.json",
                     args.storage_account)
        upload_audit(history_path, "orchestration/orchestration_history.csv", args.storage_account)
    return record


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=int, default=1, help="number of consecutive cycles")
    parser.add_argument("--force", action="store_true", help="reprocess even if the source is unchanged")
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--archive", default="data/source/archive.zip")
    parser.add_argument("--lake", default="data/lake")
    parser.add_argument("--storage-account", default="depiretaildata2026")
    args = parser.parse_args()

    if not args.local_only:
        try:
            run_az(["account", "show", "--output", "none"])
        except Exception as exc:
            print(f"Azure CLI not ready ({exc}). Run `az login` or use --local-only.")
            return 1

    results = [run_cycle(args, i) for i in range(1, args.runs + 1)]
    succeeded = sum(r["status"] == "SUCCEEDED" for r in results)
    consecutive = 0
    for r in results:
        consecutive = consecutive + 1 if r["status"] == "SUCCEEDED" else 0
    summary = {"cycles": len(results), "succeeded": succeeded, "trailing_consecutive_successes": consecutive,
               # identical curated content across reprocessed cycles = idempotent outputs
               "distinct_curated_content_hashes": len({
                   json.dumps(r["steps"][0]["curated_content_sha256"], sort_keys=True)
                   for r in results if r["steps"] and r["steps"][0].get("curated_content_sha256")}),
               "orchestration_ids": [r["orchestration_id"] for r in results]}
    print("\n" + json.dumps(summary, indent=2))
    return 0 if succeeded == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
