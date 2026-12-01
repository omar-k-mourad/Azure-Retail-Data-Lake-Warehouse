import argparse
import json
import os
from pathlib import Path
import sys

from .io import extract_archive
from .profiling import profile_archive
from .pipeline import run, run_pipeline

# Exit codes let schedulers and CI tell success, quality failures and errors apart
# (a non-zero exit marks the job execution Failed, which Data Factory turns into an alert).
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_FAILED_QUALITY = 2


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes"}


def _report(result: dict) -> int:
    print(json.dumps(result, indent=2, default=str))
    return EXIT_FAILED_QUALITY if result["status"] == "FAILED_QUALITY" else EXIT_OK


def main() -> int:
    parser = argparse.ArgumentParser(prog="retail-dwh")
    sub = parser.add_subparsers(dest="command", required=True)
    p_run = sub.add_parser("run", help="Run on a local archive into a local lake folder")
    p_run.add_argument("--archive", required=True)
    p_run.add_argument("--output", default="data/lake")
    p_run.add_argument("--format", choices=["parquet", "csv"], default="parquet")
    p_run.add_argument("--force", action="store_true",
                       help="Reprocess even if the source archive is unchanged since the last published run")
    p_run.add_argument("--full-refresh", action="store_true",
                       help="Ignore the previous curated layer (surrogate keys are reassigned 1..n)")
    p_lake = sub.add_parser(
        "run-lake", help="Run in place on ADLS Gen2: read the raw container, write processed, curated and audit")
    p_lake.add_argument("--storage-account", default=os.environ.get("STORAGE_ACCOUNT"),
                        help="ADLS Gen2 account (default: $STORAGE_ACCOUNT)")
    p_lake.add_argument("--format", choices=["parquet", "csv"], default="parquet")
    p_lake.add_argument("--force", action="store_true", default=_env_flag("FORCE_REPROCESS"),
                        help="Reprocess even if raw is unchanged (default: $FORCE_REPROCESS)")
    p_lake.add_argument("--full-refresh", action="store_true",
                        help="Ignore the previous curated layer (surrogate keys are reassigned 1..n)")
    p_rep = sub.add_parser(
        "replay", help="Simulate the shop: release the next day of Olist history into raw/extracts/<day>/")
    p_rep.add_argument("--storage-account", default=os.environ.get("STORAGE_ACCOUNT"),
                       help="ADLS Gen2 account (default: $STORAGE_ACCOUNT)")
    p_rep.add_argument("--lake-folder", help="Use a local lake folder instead of ADLS (development)")
    p_rep.add_argument("--days", type=int, default=int(os.environ.get("REPLAY_DAYS", "1")),
                       help="Days to release (default: $REPLAY_DAYS or 1)")
    p_rep.add_argument("--base-date", default=os.environ.get("REPLAY_BASE_DATE", "2018-07-31"),
                       help="History cut for the first (base) extract (default 2018-07-31)")
    p_rep.add_argument("--reset", action="store_true", default=_env_flag("REPLAY_RESET"),
                       help="Remove the daily extracts and go back to the base extract (default: $REPLAY_RESET)")
    p_prof = sub.add_parser("profile", help="Extract and profile source data")
    p_prof.add_argument("--archive", required=True)
    p_prof.add_argument("--output", default="reports/profile")
    args = parser.parse_args()

    if args.command == "replay":
        from datetime import date
        from .lake import Lake
        from .replay import replay
        if not (args.lake_folder or args.storage_account):
            parser.error("--storage-account, $STORAGE_ACCOUNT or --lake-folder is required")
        lake = Lake.local(args.lake_folder) if args.lake_folder else Lake.adls(args.storage_account)
        try:
            result = replay(lake, days=args.days, base_date=date.fromisoformat(args.base_date),
                            reset=args.reset)
        except Exception as exc:
            print(f"REPLAY ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
            return EXIT_ERROR
        print(json.dumps(result, indent=2, default=str))
        return EXIT_OK

    if args.command in ("run", "run-lake"):
        try:
            if args.command == "run":
                result = run_pipeline(args.archive, args.output, args.format,
                                      force=args.force or args.full_refresh,
                                      incremental=not args.full_refresh)
            else:
                if not args.storage_account:
                    parser.error("--storage-account or $STORAGE_ACCOUNT is required")
                from .lake import Lake
                from .sources import LakeRawSource
                lake = Lake.adls(args.storage_account)
                result = run(LakeRawSource(lake), lake, args.format,
                             force=args.force or args.full_refresh,
                             incremental=not args.full_refresh)
        except Exception as exc:
            print(f"PIPELINE ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
            return EXIT_ERROR
        return _report(result)
    extracted = extract_archive(args.archive, Path(args.output) / "raw")
    print(profile_archive(extracted, args.output).to_string(index=False))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
