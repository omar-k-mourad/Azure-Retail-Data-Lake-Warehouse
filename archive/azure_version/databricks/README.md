# databricks: PySpark notebooks

The Spark implementation of the pipeline, written to produce exactly the same star schema as the tested Python pipeline in `src/retail_dwh`. Imported into workspace `dbw-depi-retail` under `/Shared/depi/`.

| Notebook | Reads | Writes | Fails when |
|---|---|---|---|
| `NB_01_RawToProcessed.py` | 9 CSVs in `raw` | Delta per entity in `processed/delta/`; counts in `audit/databricks/` | raw and processed counts differ |
| `NB_02_QualityAndCurated.py` | `processed/delta/`, published curated keys | Quality results and quarantine in `audit/databricks/`; Delta star schema in `curated/delta/` (fact partitioned by year, month; Z-ordered by product_key) | any CRITICAL rule fails (nothing is published) |
| `NB_03_ValidateAndReconcile.py` | Spark and reference curated tables | Validation results in `audit/databricks/` | any key, grain, reconciliation or parity check fails |

Parameters (notebook widgets): `storage_account`, `run_id`, and `simulate_failure` for NB_01.

## Status: not yet running on the data

The notebooks run on serverless Spark but cannot read the lake. Spark reaches ADLS through a Unity Catalog storage credential backed by the access connector `dbac-depi-retail`. The catalog is shared across the university, and Databricks refuses to register the credential from the team account (the university account is not fully linked in Databricks). Registering it as the Data Factory identity also failed. Classic clusters cannot start in UAE North. See [`docs/DELIVERY_STATUS.md`](../docs/DELIVERY_STATUS.md) for the remaining options.

## Running them once access exists

```powershell
.\.venv\Scripts\python.exe scripts\run_databricks_job.py serverless manual-test
```

or run Data Factory with `run_spark = true` (after switching its notebook step to serverless compute).

## Re-importing after an edit

```powershell
az databricks workspace show -g rg-depi-retail-dev -n dbw-depi-retail --query workspaceUrl -o tsv
```

then import each file as a SOURCE notebook (language Python) into `/Shared/depi/` with the Databricks workspace import API or the workspace UI.
