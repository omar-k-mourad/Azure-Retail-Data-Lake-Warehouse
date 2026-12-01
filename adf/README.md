# adf: Azure Data Factory definitions

JSON copies of what is deployed in Data Factory `adf-depi-retail-2026` (resource group `rg-depi-retail-dev`, UAE North). The factory authenticates everywhere with its system-assigned managed identity; no secrets are stored.

| Folder | Object | Purpose |
|---|---|---|
| `linkedService/` | `LS_ADLS` | The storage account `depiretaildata2026` |
| | `LS_AzureSql` | Database `sqldb-depi-retail` on `sql-depi-retail-2026` |
| | `LS_Databricks` | Workspace `dbw-depi-retail` (see the note below) |
| `dataset/` | `DS_CuratedParquet` | `curated/<table>/data.parquet`, parameter `table` |
| | `DS_SqlStaging` | `stg.<tableName>`, parameter `tableName` |
| | `DS_AuditJson` | A JSON file in the `audit` container, parameters `folder` and `file` (read by the Lookups) |
| `pipeline/` | `PL_Retail_EndToEnd` | The whole platform: Python pipeline job → optional Spark notebooks → warehouse load when curated changed → success record or failure alert |
| `trigger/` | `TR_Raw_Extract_Ready` | Storage event trigger: runs `PL_Retail_EndToEnd` when `raw/extracts/<day>/_ready.json` is written (a daily extract is complete) |
| | `TR_Daily_0200_UTC` | Runs `PL_Retail_EndToEnd` every day at 02:00 UTC (safety net; on unchanged data it costs about a minute) |
| | `PL_Bootstrap_UnityCatalog` | One-time attempt to register the Spark storage credential as the factory's identity (failed; see `docs/DELIVERY_STATUS.md`) |

## PL_Retail_EndToEnd

| Step | Activity | Behaviour |
|---|---|---|
| 1 | `Start_Python_Pipeline_Job` | Starts the Container Apps job `caj-depi-retail-pipeline` through the Azure Resource Manager API (factory identity, role Container Apps Jobs Operator). The job runs `retail-dwh run-lake`: raw → processed → curated in ADLS, 38 quality rules, quarantine, reconciliation, drift |
| 2 | `Wait_For_Python_Job` | Polls the job execution every 15 s until it is Succeeded, Failed, Stopped or Degraded (timeout 45 min) |
| 3 | `Check_Python_Job_Succeeded` | Fails the run (`DEPI-PYTHON-JOB-FAILED`) when the job did not succeed, for example on a CRITICAL quality failure. Curated keeps its last good version |
| 4 | `If_Run_Spark_Notebooks` | NB_01 → NB_03 when `run_spark = true` (off until Spark can read the lake) |
| 5 | `Lookup_Curated_State`, `Lookup_Last_Warehouse_Load` | Read `audit/state/pipeline_state.json` (published curated run) and `audit/adf/last_warehouse_load.json` (curated run last loaded into SQL) |
| 6 | `If_Warehouse_Needs_Load` | Only when the two differ, or `force_warehouse_load` / `simulate_failure` is true: 5 parallel copies to `stg` (retry 2) → `usp_swap_from_staging` (one transaction; `dw.LoadAudit.source` records the curated run) → update the marker. Otherwise the warehouse is left alone and the serverless database stays paused |
| 7a | `Record_Success` | Writes `audit/adf/runs/<run>.json` with the trigger, job execution, curated run and warehouse action (`loaded` or `skipped_curated_unchanged`) |
| 7b | `Record_Failure_Alert` → `Fail_With_Handled_Error` | Writes `audit/alerts/adf_<run>.json`, then fails the run with `DEPI-PIPELINE-FAILED` |

| Parameter | Default | Meaning |
|---|---|---|
| `storage_account` | `depiretaildata2026` | Lake account for the audit records |
| `python_job_id` | resource ID of `caj-depi-retail-pipeline` | The Container Apps job to start |
| `force_warehouse_load` | `false` | Reload the warehouse even if curated did not change |
| `run_spark` | `false` | Run NB_01–NB_03 before the warehouse load |
| `simulate_failure` | `false` | Point the fact copy at a missing file to demonstrate failure handling |

The pipeline's concurrency is 1: a run started while another is in progress waits in the queue, so curated publishing and the warehouse swap never overlap.

It runs on its own when a daily extract lands (`TR_Raw_Extract_Ready`, started by `azure/replay_next_day.ps1`) and every day at 02:00 UTC (`TR_Daily_0200_UTC`). To run and follow it now, from the repository root:

```powershell
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --force-warehouse-load
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --simulate-failure
```

To reprocess an unchanged raw zone, start the job directly, then run the pipeline:

```powershell
$img = az containerapp job show -g rg-depi-retail-dev -n caj-depi-retail-pipeline --query "properties.template.containers[0].image" -o tsv
az containerapp job start -g rg-depi-retail-dev -n caj-depi-retail-pipeline --image $img --cpu 1 --memory 2Gi --env-vars STORAGE_ACCOUNT=depiretaildata2026 FORCE_REPROCESS=true
```

An override replaces the whole container definition, so the image, resources and `STORAGE_ACCOUNT` must be repeated. A forced run publishes a new curated version, so the next pipeline run reloads the warehouse.

Results on 30 Nov: a first run loaded the warehouse in 246 s; a run on unchanged data finished in 84 s with the load skipped; the copy-failure demo and a job-failure test both ended Failed with an alert blob and the warehouse untouched.

## Redeploying a definition

`azure/deploy_pipeline_job.ps1 -SkipBuild` redeploys `DS_AuditJson`, the pipeline and both triggers (and keeps everything else). By hand, for the daily trigger (the event trigger works the same way):

```powershell
az datafactory pipeline create -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n PL_Retail_EndToEnd --pipeline "@adf/pipeline/PL_Retail_EndToEnd.json"
az datafactory trigger stop  -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n TR_Daily_0200_UTC
az datafactory trigger create -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n TR_Daily_0200_UTC --properties "@adf/trigger/TR_Daily_0200_UTC.json"
az datafactory trigger start -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n TR_Daily_0200_UTC
```

A trigger must be stopped before it can be changed. The event trigger needs the `Microsoft.EventGrid` resource provider registered on the subscription (done 1 Dec; the deploy script checks it). Use the same pattern with `az datafactory linked-service create` and `az datafactory dataset create` (pass the `properties` object).

## Prerequisites in other services

- Container Apps: the factory identity has Container Apps Jobs Operator on `caj-depi-retail-pipeline` (start and read only).
- Storage: the factory identity has Storage Blob Data Reader on `curated` and Contributor on `audit`.
- SQL: a database user `[adf-depi-retail-2026]` FROM EXTERNAL PROVIDER with SELECT, INSERT and ALTER on schema `stg` and EXECUTE on `dw.usp_swap_from_staging`; the server firewall allows Azure services.
- Databricks: Contributor on the workspace.

**Note:** `LS_Databricks` points at the cluster `depi-single-node`, which cannot start in UAE North (no VM size available to this subscription). Keep `run_spark = false` until Spark has lake access; the notebook step will then move to serverless compute.
