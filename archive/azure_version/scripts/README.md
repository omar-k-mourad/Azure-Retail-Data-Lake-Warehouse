# scripts

Command-line tools around the pipeline. Run them from the repository root with the project environment, for example `.\.venv\Scripts\python.exe scripts\orchestrate.py`. Everything except `--local-only` / `--source local` needs `az login`.

| Script | Purpose | Main options | Output |
|---|---|---|---|
| `orchestrate.py` | Development cycle from a PC: pipeline → tests → sync → Azure validation → analytics; alerts on failure. Production runs in Azure instead (Data Factory + Container Apps job) | `--runs N`, `--force`, `--local-only` | `reports/orchestration/` |
| `validate_azure_curated.py` | Downloads curated Parquet from ADLS; 18 grain, key and orphan checks | `--storage-account` | `reports/azure_validation/` |
| `run_analytics.py` | Runs the 14 queries with timings and the 10-second SLA | `--source local\|azure\|warehouse` | `reports/analytics/` |
| `load_warehouse.py` | Applies `sql/10`, loads curated from ADLS into `stg`, runs the swap, 11 checks | `--source azure\|local` | `reports/warehouse/` |
| `run_adf_pipeline.py` | Runs `PL_Retail_EndToEnd` now (it also runs daily on its own) and follows every activity | `--runs N`, `--force-warehouse-load`, `--simulate-failure`, `--run-spark` | `reports/adf/adf_run_history.csv` |
| `run_databricks_job.py` | Runs NB_01 → NB_02 → NB_03 as one Databricks job | `[serverless\|<cluster_id>] [run_id] [simulate_failure]` | console |
| `security_test.py` | 13 positive and negative storage access tests | `--analyst` (run as a second account) | `reports/security/` |
| `azcli.py` | Helper: finds the Azure CLI and calls it without `cmd.exe`, so arguments with `(`, `)` or `&` are not corrupted on Windows | library | |
| `dbx.py` | Helper: Databricks REST calls with an Entra ID token (no personal access tokens) | library | |

Exit codes: 0 means success; any other value means a failed step or check, so the scripts can be chained or scheduled.
