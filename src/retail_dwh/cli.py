import argparse
import json
from pathlib import Path
import sys

from .io import extract_archive
from .profiling import profile_archive
from .pipeline import run_pipeline

# Exit codes are consumed by scripts/orchestrate.py and CI.
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_FAILED_QUALITY = 2


def main() -> int:
    parser = argparse.ArgumentParser(prog="retail-dwh")
    sub = parser.add_subparsers(dest="command", required=True)
    p_run = sub.add_parser("run", help="Run the local end-to-end pipeline")
    p_run.add_argument("--archive", required=True)
    p_run.add_argument("--output", default="data/lake")
    p_run.add_argument("--format", choices=["parquet", "csv"], default="parquet")
    p_run.add_argument("--force", action="store_true",
                       help="Reprocess even if the source archive is unchanged since the last published run")
    p_run.add_argument("--full-refresh", action="store_true",
                       help="Ignore the previous curated layer (surrogate keys are reassigned 1..n)")
    p_prof = sub.add_parser("profile", help="Extract and profile source data")
    p_prof.add_argument("--archive", required=True)
    p_prof.add_argument("--output", default="reports/profile")
    args = parser.parse_args()

    if args.command == "run":
        try:
            result = run_pipeline(args.archive, args.output, args.format,
                                  force=args.force or args.full_refresh,
                                  incremental=not args.full_refresh)
        except Exception as exc:
            print(f"PIPELINE ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
            return EXIT_ERROR
        print(json.dumps(result, indent=2, default=str))
        return EXIT_FAILED_QUALITY if result["status"] == "FAILED_QUALITY" else EXIT_OK
    extracted = extract_archive(args.archive, Path(args.output) / "raw")
    print(profile_archive(extracted, args.output).to_string(index=False))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
