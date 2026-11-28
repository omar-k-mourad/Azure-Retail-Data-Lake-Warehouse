#!/usr/bin/env python3
"""Load the curated star schema from ADLS Gen2 into the Azure SQL warehouse (FR-10).

Manual alternative to the Data Factory load (same staging tables and swap procedure).
Replaces the Synapse dedicated-pool load kept in archive/synapse_design/sql/05_dedicated_load.sql.

Flow:
  1. Apply DDL + views + analyst role (sql/10_azure_sql_warehouse.sql, idempotent).
  2. Read the five curated Parquet tables DIRECTLY FROM ADLS (az://curated/..., Entra ID).
  3. Bulk-copy into the stg.* tables (source types, no constraints, fast).
  4. EXEC dw.usp_swap_from_staging: ONE transaction converts types, replaces dw.*, checks
     counts and logs dw.LoadAudit. Enforced PK/FK reject any orphan or duplicate; on any error
     it rolls back and the previous warehouse contents remain (atomic, idempotent reload).
     Data Factory uses the same procedure after its Copy activities fill stg.*.
  5. Reconcile: warehouse row counts and total sales == curated (FR-10, K4).

Authentication: Entra ID only (the signed-in az CLI identity). No SQL passwords exist.

    python scripts/load_warehouse.py
    python scripts/load_warehouse.py --source local    # read data/lake/curated instead of ADLS
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import time

import duckdb
import mssql_python
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_executable  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DDL = ROOT / "sql" / "10_azure_sql_warehouse.sql"
# load order respects foreign keys (dimensions first); delete order is the reverse
TABLES = [
    ("dim_date", "dw.DimDate"),
    ("dim_product", "dw.DimProduct"),
    ("dim_customer", "dw.DimCustomer"),
    ("dim_store", "dw.DimStore"),
    ("fact_sales", "dw.FactSales"),
]
# stg.* column order = curated Parquet column order (sql/10_azure_sql_warehouse.sql)
COLUMNS = {
    "dim_date": ["full_date", "date_key", "day", "month", "month_name", "quarter", "year"],
    "dim_product": ["product_key", "product_id", "product_category_name", "product_name_lenght",
                    "product_description_lenght", "product_photos_qty", "product_weight_g", "product_length_cm",
                    "product_height_cm", "product_width_cm", "product_category_name_english"],
    "dim_customer": ["customer_key", "customer_id", "customer_unique_id", "customer_zip_code_prefix",
                     "customer_city", "customer_state"],
    "dim_store": ["store_key", "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "fact_sales": ["order_id", "order_item_id", "product_key", "customer_key", "store_key", "date_key",
                   "sales_amount", "freight_value", "order_status"],
}


def connection_string(server: str, database: str) -> str:
    return (f"Server=tcp:{server}.database.windows.net,1433;Database={database};"
            "Authentication=ActiveDirectoryDefault;Encrypt=yes;TrustServerCertificate=no")


def connect(server: str, database: str):
    # Serverless databases resume from auto-pause on first connect (can take ~1 min).
    last = None
    for attempt in range(4):
        try:
            return mssql_python.connect(connection_string(server, database))
        except Exception as exc:  # database resuming / transient
            last = exc
            print(f"  connect attempt {attempt + 1} failed ({str(exc)[:90]}...); retrying")
            time.sleep(20)
    raise last


def run_script(cur, path: Path) -> None:
    batches = [b.strip() for b in path.read_text(encoding="utf-8").split("\nGO") if b.strip()]
    for batch in batches:
        cur.execute(batch)


def read_curated(source: str, account: str) -> dict[str, pd.DataFrame]:
    if source == "local":
        return {t: pd.read_parquet(ROOT / "data" / "lake" / "curated" / t / "data.parquet") for t, _ in TABLES}
    os.environ["PATH"] = str(Path(az_executable()).parent) + os.pathsep + os.environ["PATH"]
    con = duckdb.connect()
    con.execute("INSTALL azure; LOAD azure;")
    con.execute(f"CREATE SECRET adls (TYPE azure, PROVIDER credential_chain, CHAIN 'cli', ACCOUNT_NAME '{account}')")
    try:
        con.execute("SET azure_transport_option_type = 'curl'")
    except duckdb.Error:
        pass
    return {t: con.execute(f"SELECT * FROM read_parquet('az://curated/{t}/data.parquet')").df() for t, _ in TABLES}


def to_rows(table: str, frame: pd.DataFrame) -> list[tuple]:
    """Rows in stg column order with source (loose) types; type conversion happens in SQL."""
    frame = frame[COLUMNS[table]].copy()
    if table == "dim_date":
        # same representation ADF sends: INT64 nanoseconds since epoch (converted in usp_swap_from_staging)
        frame["full_date"] = pd.to_datetime(frame["full_date"], utc=True).astype("int64")
    frame = frame.astype(object).where(frame.notna(), None)
    out = []
    for row in frame.itertuples(index=False, name=None):
        out.append(tuple(v.item() if hasattr(v, "item") else (v.to_pydatetime() if hasattr(v, "to_pydatetime") else v)
                         for v in row))
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default="sql-depi-retail-2026")
    parser.add_argument("--database", default="sqldb-depi-retail")
    parser.add_argument("--storage-account", default="depiretaildata2026")
    parser.add_argument("--source", choices=["azure", "local"], default="azure")
    parser.add_argument("--output-dir", default=str(ROOT / "reports" / "warehouse"))
    args = parser.parse_args()
    os.environ["PATH"] = str(Path(az_executable()).parent) + os.pathsep + os.environ["PATH"]
    started = time.perf_counter()
    manifest_path = ROOT / "data" / "lake" / "run_manifest.json"
    run_id = json.loads(manifest_path.read_text()).get("run_id") if manifest_path.exists() else None

    print(f"Reading curated tables from {args.source} ...")
    frames = read_curated(args.source, args.storage_account)
    curated_counts = {t: len(f) for t, f in frames.items()}
    curated_sales = round(float(frames["fact_sales"]["sales_amount"].sum()), 2)

    con = connect(args.server, args.database)
    con.autocommit = True
    cur = con.cursor()
    print("Applying DDL, views and analyst role ...")
    run_script(cur, DDL)
    for table, target in TABLES:
        stg = target.replace("dw.", "stg.")
        cur.execute(f"TRUNCATE TABLE {stg}")
        rows = to_rows(table, frames[table])
        t0 = time.perf_counter()
        cur.bulkcopy(stg, rows, batch_size=20000, timeout=600, table_lock=True)
        print(f"  staged {len(rows):>7} rows -> {stg} in {time.perf_counter() - t0:.1f}s")

    print("Swapping staging into dw.* in one transaction (dw.usp_swap_from_staging) ...")
    try:
        cur.execute("EXEC dw.usp_swap_from_staging @pipeline_run_id = ?, @source = ?", (run_id, f"script:{args.source}"))
    except Exception:
        print("  load FAILED and was rolled back; previous warehouse contents kept")
        raise

    # ---------------- reconciliation ----------------
    checks = []
    wh_counts = {}
    for table, target in TABLES:
        cur.execute(f"SELECT COUNT_BIG(*) FROM {target}")
        wh_counts[table] = int(cur.fetchone()[0])
        checks.append({"check": f"row count {table}", "curated": curated_counts[table],
                       "warehouse": wh_counts[table], "pass": wh_counts[table] == curated_counts[table]})
    cur.execute("SELECT CAST(SUM(sales_amount) AS DECIMAL(14,2)) FROM dw.FactSales")
    wh_sales = float(cur.fetchone()[0])
    checks.append({"check": "total sales_amount", "curated": curated_sales, "warehouse": wh_sales,
                   "pass": abs(wh_sales - curated_sales) < 0.01})
    cur.execute("SELECT COUNT(*) FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID('dw.FactSales') AND is_not_trusted = 0")
    trusted_fks = int(cur.fetchone()[0])
    checks.append({"check": "enforced & trusted fact foreign keys", "curated": 4, "warehouse": trusted_fks,
                   "pass": trusted_fks == 4})
    for view in ("vw_sales_detail", "vw_monthly_sales_by_store_category", "vw_customer_purchase_history", "vw_top_performers"):
        cur.execute(f"SELECT COUNT_BIG(*) FROM rpt.{view}")
        n = int(cur.fetchone()[0])
        checks.append({"check": f"view rpt.{view} returns rows", "curated": None, "warehouse": n, "pass": n > 0})

    duration = round(time.perf_counter() - started, 2)
    con.close()

    passed = sum(c["pass"] for c in checks)
    for c in checks:
        print(f"  [{'PASS' if c['pass'] else 'FAIL'}] {c['check']}: curated={c['curated']} warehouse={c['warehouse']}")
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report = {"loaded_at_utc": stamp, "pipeline_run_id": run_id, "source": args.source,
              "server": f"{args.server}.database.windows.net", "database": args.database,
              "duration_seconds": duration, "checks": checks, "passed": passed, "total": len(checks)}
    (out / f"warehouse_load_{stamp}.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"\n{passed}/{len(checks)} warehouse checks passed in {duration}s")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
