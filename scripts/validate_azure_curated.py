
#!/usr/bin/env python3

"""
Azure Curated Data Validation
DEPI - Cloud Retail Data Engineering Project

Purpose:
1. Download Curated Parquet files from Azure ADLS Gen2.
2. Validate Fact Sales grain.
3. Validate Dimension Primary Keys.
4. Validate Fact Foreign Keys.
5. Detect orphan records.
6. Generate CSV and JSON validation reports.

Requirements:
    pip install pandas pyarrow

Azure requirements:
    Azure CLI installed
    az login
    Storage Blob Data Reader permission
"""

import argparse
import json
import subprocess
import shutil
import sys

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_command  # noqa: E402


# ============================================================
# CONFIGURATION
# ============================================================

DEFAULT_STORAGE_ACCOUNT = "depiretaildata2026"
DEFAULT_CONTAINER = "curated"

BLOBS = {
    "fact_sales": "fact_sales/data.parquet",
    "dim_customer": "dim_customer/data.parquet",
    "dim_product": "dim_product/data.parquet",
    "dim_store": "dim_store/data.parquet",
    "dim_date": "dim_date/data.parquet",
}

RELATIONSHIPS = {
    "product_key": "dim_product",
    "customer_key": "dim_customer",
    "store_key": "dim_store",
    "date_key": "dim_date",
}


# ============================================================
# AZURE DOWNLOAD
# ============================================================

def download_blob(
    storage_account: str,
    container: str,
    blob: str,
    target: Path
) -> None:

    target.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    command = [
        *az_command(),
        "storage",
        "blob",
        "download",
        "--account-name",
        storage_account,
        "--container-name",
        container,
        "--name",
        blob,
        "--file",
        str(target),
        "--auth-mode",
        "login",
        "--overwrite",
        "true",
        "--only-show-errors",
        "--output",
        "none",
    ]

    try:

        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False
        )

    except FileNotFoundError:

        raise RuntimeError(
            "Azure CLI (az) was not found. "
            "Install Azure CLI and reopen PowerShell."
        )

    if result.returncode != 0:

        error = (
            result.stderr
            or result.stdout
        ).strip()

        raise RuntimeError(
            f"Download failed: {container}/{blob}\n{error}"
        )

    if (
        not target.exists()
        or target.stat().st_size == 0
    ):

        raise RuntimeError(
            f"Downloaded file is missing or empty: {target}"
        )


# ============================================================
# SAFE VALUE CONVERSION
# ============================================================

def safe_value(value: Any) -> Any:

    if hasattr(value, "item"):

        try:
            value = value.item()

        except (ValueError, TypeError):
            pass

    if pd.isna(value):
        return None

    if isinstance(
        value,
        (str, int, float, bool)
    ):
        return value

    if value is None:
        return None

    return str(value)


# ============================================================
# MAIN VALIDATION
# ============================================================

def main() -> int:

    parser = argparse.ArgumentParser(
        description="Validate Azure Curated Parquet data."
    )

    parser.add_argument(
        "--storage-account",
        default=DEFAULT_STORAGE_ACCOUNT
    )

    parser.add_argument(
        "--container",
        default=DEFAULT_CONTAINER
    )

    parser.add_argument(
        "--output-dir",
        default="reports/azure_validation"
    )

    args = parser.parse_args()

    output_dir = (
        Path.cwd() / args.output_dir
    ).resolve()

    download_dir = (
        output_dir / "downloaded"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    run_id = datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")

    print("=" * 60)
    print("AZURE CURATED DATA VALIDATION")
    print("=" * 60)

    print(
        f"Storage Account: {args.storage_account}"
    )

    print(
        f"Container: {args.container}"
    )

    print("\nDownloading Curated Parquet files...")

    # --------------------------------------------------------
    # DOWNLOAD FILES
    # --------------------------------------------------------

    local_files = {}

    for entity, blob in BLOBS.items():

        target = (
            download_dir /
            f"{entity}.parquet"
        )

        print(f"\nDownloading: {blob}")

        download_blob(
            args.storage_account,
            args.container,
            blob,
            target
        )

        local_files[entity] = target

        print(
            f"Downloaded successfully: "
            f"{target.stat().st_size:,} bytes"
        )

    # --------------------------------------------------------
    # READ PARQUET FILES
    # --------------------------------------------------------

    print("\nReading Parquet files...")

    frames = {}

    for entity, path in local_files.items():

        frames[entity] = (
            pq.read_table(path).to_pandas()
        )

    fact = frames["fact_sales"]

    required_fact_columns = {
        "order_id",
        "order_item_id",
        "product_key",
        "customer_key",
        "store_key",
        "date_key",
    }

    missing_columns = (
        required_fact_columns
        - set(fact.columns)
    )

    if missing_columns:

        raise RuntimeError(
            "Fact Sales missing columns: "
            + ", ".join(sorted(missing_columns))
        )

    checks = []

    # --------------------------------------------------------
    # CHECK REPORT HELPER
    # --------------------------------------------------------

    def add_check(
        name,
        entity,
        actual,
        expected,
        passed,
        note=""
    ):

        checks.append({

            "check": name,

            "entity": entity,

            "actual": safe_value(actual),

            "expected": safe_value(expected),

            "status": (
                "PASS"
                if passed
                else "FAIL"
            ),

            "note": note,

        })

    # --------------------------------------------------------
    # FACT SALES GRAIN VALIDATION
    # --------------------------------------------------------

    print("\nValidating Fact Sales grain...")

    duplicate_sales_keys = int(
        fact.duplicated(
            [
                "order_id",
                "order_item_id"
            ]
        ).sum()
    )

    unique_sales_keys = int(
        fact[
            [
                "order_id",
                "order_item_id"
            ]
        ].drop_duplicates().shape[0]
    )

    add_check(
        "duplicate_order_id_order_item_id",
        "fact_sales",
        duplicate_sales_keys,
        0,
        duplicate_sales_keys == 0,
        "Expected grain: one row per order_id + order_item_id."
    )

    add_check(
        "unique_sales_keys_match_fact_rows",
        "fact_sales",
        unique_sales_keys,
        len(fact),
        unique_sales_keys == len(fact)
    )

    # --------------------------------------------------------
    # DIMENSION AND FOREIGN KEY VALIDATION
    # --------------------------------------------------------

    print("\nValidating Dimension Keys and Relationships...")

    relationships = {}

    for fact_key, dimension_name in RELATIONSHIPS.items():

        dimension = frames[dimension_name]

        if fact_key not in dimension.columns:

            raise RuntimeError(
                f"{dimension_name} is missing key column "
                f"{fact_key}. Found columns: "
                f"{list(dimension.columns)}"
            )

        dimension_keys = dimension[fact_key]

        # Null dimension keys
        null_dimension_keys = int(
            dimension_keys.isna().sum()
        )

        # Duplicate dimension keys
        duplicate_dimension_keys = int(
            dimension_keys.duplicated().sum()
        )

        # Null fact foreign keys
        null_fact_keys = int(
            fact[fact_key].isna().sum()
        )

        # Referential integrity
        fact_values = set(
            fact[fact_key].dropna().tolist()
        )

        dimension_values = set(
            dimension_keys.dropna().tolist()
        )

        orphan_keys = (
            fact_values
            - dimension_values
        )

        add_check(
            "dimension_primary_key_nulls",
            dimension_name,
            null_dimension_keys,
            0,
            null_dimension_keys == 0
        )

        add_check(
            "dimension_primary_key_duplicates",
            dimension_name,
            duplicate_dimension_keys,
            0,
            duplicate_dimension_keys == 0
        )

        add_check(
            "fact_foreign_key_nulls",
            "fact_sales",
            null_fact_keys,
            0,
            null_fact_keys == 0,
            f"Foreign key: {fact_key}"
        )

        add_check(
            "orphan_fact_foreign_keys",
            "fact_sales",
            len(orphan_keys),
            0,
            len(orphan_keys) == 0,
            f"{fact_key} -> "
            f"{dimension_name}.{fact_key}"
        )

        relationships[fact_key] = {

            "dimension": dimension_name,

            "dimension_rows": int(
                len(dimension)
            ),

            "distinct_fact_keys": len(
                fact_values
            ),

            "orphan_key_count": len(
                orphan_keys
            ),

            "sample_orphan_keys": [
                safe_value(value)
                for value in list(orphan_keys)[:10]
            ],

        }

    # --------------------------------------------------------
    # FINAL STATUS
    # --------------------------------------------------------

    failed_checks = [
        check
        for check in checks
        if check["status"] == "FAIL"
    ]

    status = (
        "SUCCESS"
        if not failed_checks
        else "FAILED"
    )

    # --------------------------------------------------------
    # BUILD JSON REPORT
    # --------------------------------------------------------

    report = {

        "run_id": run_id,

        "generated_at_utc": (
            datetime.now(
                timezone.utc
            ).isoformat()
        ),

        "storage_account": (
            args.storage_account
        ),

        "container": args.container,

        "status": status,

        "total_check_count": len(checks),

        "passed_check_count": (
            len(checks)
            - len(failed_checks)
        ),

        "failed_check_count": len(
            failed_checks
        ),

        "entities": {

            name: {

                "rows": int(len(frame)),

                "columns": list(
                    frame.columns
                ),

                "downloaded_bytes": int(
                    local_files[name].stat().st_size
                ),

            }

            for name, frame in frames.items()

        },

        "relationships": relationships,

        "checks": checks,

    }

    # --------------------------------------------------------
    # EXPORT CSV AND JSON
    # --------------------------------------------------------

    csv_path = (
        output_dir /
        f"azure_curated_validation_{run_id}.csv"
    )

    json_path = (
        output_dir /
        f"azure_curated_validation_{run_id}.json"
    )

    pd.DataFrame(
        checks
    ).to_csv(
        csv_path,
        index=False,
        encoding="utf-8-sig"
    )

    json_path.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    # --------------------------------------------------------
    # PRINT SUMMARY
    # --------------------------------------------------------

    print("\n" + "=" * 60)
    print("AZURE CURATED VALIDATION SUMMARY")
    print("=" * 60)

    for name, frame in frames.items():

        print(
            f"{name}: "
            f"{len(frame):,} rows, "
            f"{len(frame.columns)} columns"
        )

    print("\nTotal Checks:", len(checks))

    print(
        "Passed Checks:",
        len(checks) - len(failed_checks)
    )

    print(
        "Failed Checks:",
        len(failed_checks)
    )

    print(
        "Overall Status:",
        status
    )

    print("\nCSV Report:")
    print(csv_path)

    print("\nJSON Report:")
    print(json_path)

    print("\nDownloaded Files:")
    print(download_dir)

    if failed_checks:

        print("\nFAILED CHECKS:")

        for check in failed_checks:

            print(
                f"{check['entity']} / "
                f"{check['check']}: "
                f"actual={check['actual']}, "
                f"expected={check['expected']}"
            )

        return 1

    print(
        "\nAll Azure Curated validation checks passed."
    )

    return 0


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        raise SystemExit(
            main()
        )

    except (
        RuntimeError,
        OSError,
        ValueError
    ) as exc:

        print(
            f"\nERROR: {exc}",
            file=sys.stderr
        )

        raise SystemExit(1)
