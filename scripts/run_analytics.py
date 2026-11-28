#!/usr/bin/env python3
"""Run the analytical SQL suite over the curated star schema and time every query.

No-cost substitute for Synapse Serverless SQL: DuckDB executes SQL directly over the
curated Parquet files, either locally or straight from ADLS Gen2 using the signed-in
Azure CLI identity (Entra ID; no keys, no SAS, no provisioned compute).

    python scripts/run_analytics.py --source local
    python scripts/run_analytics.py --source azure --storage-account depiretaildata2026
    python scripts/run_analytics.py --source warehouse   # T-SQL on the Azure SQL warehouse (NFR-01)

Outputs (reports/analytics/<source>_<timestamp>/):
    Qxx_<name>.csv      query results
    timings.csv         cold + warm timings per query, row counts, pass/fail vs SLA
    summary.json        aggregate performance evidence (target: >=90% of queries < 10 s)
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import statistics
import sys
import time

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_executable  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
TABLES = ["fact_sales", "dim_product", "dim_customer", "dim_store", "dim_date"]
SLA_SECONDS = 10.0
SLA_TARGET_PCT = 90.0


def load_queries(path: Path) -> list[tuple[str, str]]:
    text = path.read_text(encoding="utf-8")
    parts = re.split(r"^-- name:\s*(\S+)\s*$", text, flags=re.MULTILINE)
    return [(parts[i], parts[i + 1].strip().rstrip(";")) for i in range(1, len(parts), 2)]


def connect(source: str, lake: Path, account: str, container: str) -> tuple[duckdb.DuckDBPyConnection, str]:
    con = duckdb.connect()
    if source == "local":
        base = (lake / "curated").as_posix()
        location = str(lake / "curated")
    else:
        # The azure extension's credential chain shells out to `az account get-access-token`.
        os.environ["PATH"] = str(Path(az_executable()).parent) + os.pathsep + os.environ["PATH"]
        con.execute("INSTALL azure; LOAD azure;")
        con.execute(f"""CREATE SECRET adls (TYPE azure, PROVIDER credential_chain,
                        CHAIN 'cli', ACCOUNT_NAME '{account}')""")
        # Prefer the curl transport on Windows (more reliable than the default for HTTPS).
        try:
            con.execute("SET azure_transport_option_type = 'curl'")
        except duckdb.Error:
            pass
        base = f"az://{container}"
        location = f"https://{account}.blob.core.windows.net/{container}"
    for table in TABLES:
        con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{base}/{table}/data.parquet')")
    return con, location


class WarehouseRunner:
    """Executes T-SQL on the Azure SQL warehouse with the signed-in Entra identity."""

    def __init__(self, server: str, database: str):
        import mssql_python
        os.environ["PATH"] = str(Path(az_executable()).parent) + os.pathsep + os.environ["PATH"]
        conn_str = (f"Server=tcp:{server}.database.windows.net,1433;Database={database};"
                    "Authentication=ActiveDirectoryDefault;Encrypt=yes;TrustServerCertificate=no")
        for attempt in range(4):  # serverless DB may be resuming from auto-pause
            try:
                self.con = mssql_python.connect(conn_str)
                break
            except Exception:
                if attempt == 3:
                    raise
                time.sleep(20)
        self.con.autocommit = True

    def df(self, sql: str):
        import pandas as pd
        cur = self.con.cursor()
        cur.execute(sql)
        cols = [c[0] for c in cur.description]
        return pd.DataFrame([tuple(r) for r in cur.fetchall()], columns=cols)

    def scalar(self, sql: str):
        cur = self.con.cursor()
        cur.execute(sql)
        return cur.fetchone()[0]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=["local", "azure", "warehouse"], default="local")
    parser.add_argument("--server", default="sql-depi-retail-2026")
    parser.add_argument("--database", default="sqldb-depi-retail")
    parser.add_argument("--lake", default=str(ROOT / "data" / "lake"))
    parser.add_argument("--storage-account", default="depiretaildata2026")
    parser.add_argument("--container", default="curated")
    parser.add_argument("--sql", default=None, help="defaults to sql/09 (DuckDB) or sql/11 (T-SQL warehouse)")
    parser.add_argument("--warm-runs", type=int, default=3)
    parser.add_argument("--output-dir", default=str(ROOT / "reports" / "analytics"))
    args = parser.parse_args()

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.output_dir) / f"{args.source}_{stamp}"
    out_dir.mkdir(parents=True, exist_ok=True)
    default_sql = "11_warehouse_analytics_tsql.sql" if args.source == "warehouse" else "09_analytics_duckdb.sql"
    queries = load_queries(Path(args.sql) if args.sql else ROOT / "sql" / default_sql)

    t0 = time.perf_counter()
    if args.source == "warehouse":
        wh = WarehouseRunner(args.server, args.database)
        location = f"{args.server}.database.windows.net/{args.database}"
        wh_tables = {"fact_sales": "dw.FactSales", "dim_product": "dw.DimProduct", "dim_customer": "dw.DimCustomer",
                     "dim_store": "dw.DimStore", "dim_date": "dw.DimDate"}
        row_counts = {t: int(wh.scalar(f"SELECT COUNT_BIG(*) FROM {w}")) for t, w in wh_tables.items()}
        run_df, run_all = wh.df, wh.df
    else:
        con, location = connect(args.source, Path(args.lake), args.storage_account, args.container)
        row_counts = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES}
        run_df = lambda q: con.execute(q).df()  # noqa: E731
        run_all = lambda q: con.execute(q).fetchall()  # noqa: E731
    connect_seconds = time.perf_counter() - t0
    print(f"Source: {args.source} ({location})  setup+count {connect_seconds:.2f}s  rows={row_counts}")

    timings = []
    for name, sql in queries:
        record = {"query": name, "status": "OK", "error": ""}
        try:
            start = time.perf_counter()
            result = run_df(sql)
            cold = time.perf_counter() - start
            warm = []
            for _ in range(args.warm_runs):
                start = time.perf_counter()
                run_all(sql)
                warm.append(time.perf_counter() - start)
            result.to_csv(out_dir / f"{name}.csv", index=False)
            record.update(rows=len(result), cold_seconds=round(cold, 4),
                          warm_median_seconds=round(statistics.median(warm), 4) if warm else None)
        except Exception as exc:
            record.update(status="ERROR", error=str(exc).splitlines()[0], rows=0,
                          cold_seconds=None, warm_median_seconds=None)
        record["within_sla"] = record["status"] == "OK" and record["cold_seconds"] < SLA_SECONDS
        timings.append(record)
        print(f"  {name:<48} {record['status']:<5} rows={record['rows']:<5} "
              f"cold={record['cold_seconds']}s warm={record['warm_median_seconds']}s")

    import pandas as pd
    frame = pd.DataFrame(timings)
    frame.to_csv(out_dir / "timings.csv", index=False)
    ok = frame[frame.status == "OK"]
    within = int(frame["within_sla"].sum())
    summary = {
        "executed_at_utc": stamp,
        "engine": "Azure SQL Database (GP_S_Gen5_1 serverless)" if args.source == "warehouse" else f"DuckDB {duckdb.__version__}",
        "source": args.source,
        "location": location,
        "table_row_counts": row_counts,
        "setup_seconds": round(connect_seconds, 3),
        "query_count": len(frame),
        "queries_ok": int(len(ok)),
        "queries_within_sla": within,
        "sla_seconds": SLA_SECONDS,
        "pct_within_sla": round(100.0 * within / len(frame), 2) if len(frame) else 0.0,
        "sla_target_pct": SLA_TARGET_PCT,
        "sla_met": len(frame) > 0 and 100.0 * within / len(frame) >= SLA_TARGET_PCT,
        "max_cold_seconds": float(ok["cold_seconds"].max()) if len(ok) else None,
        "median_cold_seconds": float(ok["cold_seconds"].median()) if len(ok) else None,
        "note": "Cold = first execution in the session (for azure: includes reading Parquet over HTTPS from ADLS).",
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    frame.assign(source=args.source, run=stamp).to_csv(
        Path(args.output_dir) / f"latest_timings_{args.source}.csv", index=False)
    print(json.dumps({k: summary[k] for k in ("query_count", "queries_ok", "pct_within_sla", "sla_met",
                                               "max_cold_seconds")}, indent=2))
    print(f"Results: {out_dir}")
    return 0 if summary["queries_ok"] == summary["query_count"] and summary["sla_met"] else 1


if __name__ == "__main__":
    sys.exit(main())
