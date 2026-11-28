# adf: Azure Data Factory definitions

JSON copies of what is deployed in Data Factory `adf-depi-retail-2026` (resource group `rg-depi-retail-dev`, UAE North). The factory authenticates everywhere with its system-assigned managed identity; no secrets are stored.

| Folder | Object | Purpose |
|---|---|---|
| `linkedService/` | `LS_ADLS` | The storage account `depiretaildata2026` |
| | `LS_AzureSql` | Database `sqldb-depi-retail` on `sql-depi-retail-2026` |
| | `LS_Databricks` | Workspace `dbw-depi-retail` (see the note below) |
| `dataset/` | `DS_CuratedParquet` | `curated/<table>/data.parquet`, parameter `table` |
| | `DS_SqlStaging` | `stg.<tableName>`, parameter `tableName` |
| `pipeline/` | `PL_Retail_EndToEnd` | Optional Spark notebooks → 5 parallel copies to staging → swap procedure → success record or failure alert |
| | `PL_Bootstrap_UnityCatalog` | One-time attempt to register the Spark storage credential as the factory's identity (failed; see `docs/DELIVERY_STATUS.md`) |

## PL_Retail_EndToEnd

| Parameter | Default | Meaning |
|---|---|---|
| `storage_account` | `depiretaildata2026` | Lake account for the audit records |
| `run_spark` | `false` | Run NB_01–NB_03 before the copies |
| `simulate_failure` | `false` | Point the fact copy at a missing file to demonstrate failure handling |

Run and follow it from the repository root:

```powershell
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --runs 3
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --simulate-failure
```

## Redeploying a definition

```powershell
az datafactory pipeline create -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n PL_Retail_EndToEnd --pipeline "@adf/pipeline/PL_Retail_EndToEnd.json"
```

Use the same pattern with `az datafactory linked-service create` and `az datafactory dataset create` (pass the `properties` object).

## Prerequisites in other services

- Storage: the factory identity has Storage Blob Data Reader on `curated` and Contributor on `audit`.
- SQL: a database user `[adf-depi-retail-2026]` FROM EXTERNAL PROVIDER with SELECT, INSERT and ALTER on schema `stg` and EXECUTE on `dw.usp_swap_from_staging`; the server firewall allows Azure services.
- Databricks: Contributor on the workspace.

**Note:** `LS_Databricks` points at the cluster `depi-single-node`, which cannot start in UAE North (no VM size available to this subscription). Keep `run_spark = false` until Spark has lake access; the notebook step will then move to serverless compute.
