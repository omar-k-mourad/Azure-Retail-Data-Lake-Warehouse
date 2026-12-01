# Monitoring, alerting and security

## 1. Orchestration

Since 30 Nov the whole flow runs in Azure. Data Factory is the single orchestrator. Since 1 Dec it is event-driven: the storage event trigger `TR_Raw_Extract_Ready` starts it when a daily extract is complete (`raw/extracts/<day>/_ready.json`), and `TR_Daily_0200_UTC` runs it every day at 02:00 UTC as a safety net. The pipeline's concurrency is 1, so runs queue and never overlap.

### Data Factory: `PL_Retail_EndToEnd` (raw → warehouse)

| Step | Activity | Behaviour |
|---|---|---|
| 1 | `Start_Python_Pipeline_Job` | Starts the Container Apps job `caj-depi-retail-pipeline` (`retail-dwh run-lake`: raw → processed → curated in ADLS, quality gate, quarantine, reconciliation, drift) |
| 2 | `Wait_For_Python_Job` | Polls the job every 15 s until it ends (timeout 45 min) |
| 3 | `Check_Python_Job_Succeeded` | A failed job (exit code 1 = error, 2 = CRITICAL quality failure) fails the run with `DEPI-PYTHON-JOB-FAILED` |
| 4 | `If_Run_Spark_Notebooks` | NB_01 → NB_03 when `run_spark = true` (off until Spark can read the lake) |
| 5 | `If_Warehouse_Needs_Load` | Only when curated changed since the last load (or forced): 5 parallel copies to `stg` (retry 2) → `usp_swap_from_staging` (one transaction, logs `dw.LoadAudit`) → marker `audit/adf/last_warehouse_load.json` |
| 6a | `Record_Success` | Writes `audit/adf/runs/<run>.json` (trigger, job execution, curated run, `loaded` or `skipped_curated_unchanged`) |
| 6b | `Record_Failure_Alert` → `Fail_With_Handled_Error` | Writes `audit/alerts/adf_<run>.json`, then fails the run with `DEPI-PIPELINE-FAILED` |

Run it now and follow every activity: `scripts/run_adf_pipeline.py [--runs N] [--force-warehouse-load] [--simulate-failure]`. Results on 30 Nov: first load 246 s; unchanged data 84 s with the load skipped; copy-failure demo and job-failure test both Failed with an alert and the warehouse untouched. Details: [`adf/README.md`](../adf/README.md).

### Development orchestrator: `scripts/orchestrate.py` (PC)

Still available for development: it runs the same pipeline on the local archive, the tests, a sync to ADLS, the Azure validation and the analytics suite, and alerts on failure (alert JSON, Windows notification, optional `ALERT_WEBHOOK_URL`). It is not needed for production runs. Evidence of its earlier runs is in `reports/orchestration/`.

### Where to look

| Question | Place |
|---|---|
| Did last night's run succeed? | Data Factory Studio → Monitor → Pipeline runs, or Log Analytics table `ADFPipelineRun` |
| Which day of data did a run process? | `audit/latest/run_manifest.json` → `source` ends with `raw/extracts/<day>`; the extract's numbers are in `raw/extracts/<day>/_ready.json` |
| Why did the job fail? | Log Analytics table `ContainerAppConsoleLogs_CL` (the job prints its run manifest or the error), or `audit/latest/run_manifest.json` |
| Quality results, quarantine, drift | `audit/reports/`, `audit/quarantine/`, `audit/runs/<run>/` |
| What is in the warehouse? | `dw.LoadAudit` (`source` = `adf:curated:<curated run>`) |
| Alerts | `audit/alerts/adf_<run>.json`; e-mail if `deploy_pipeline_job.ps1 -AlertEmail` was used |

Example queries (Log Analytics workspace `log-depi-retail`):

```kusto
ADFPipelineRun | where Status in ("Succeeded", "Failed") | project TimeGenerated, RunId, Status, FailureType | order by TimeGenerated desc
ContainerAppConsoleLogs_CL | where ContainerJobName_s == "caj-depi-retail-pipeline" | project TimeGenerated, ContainerGroupName_s, Log_s | order by TimeGenerated desc
```

## 2. Drift monitoring

Each pipeline run is compared with the last **published** run (`src/retail_dwh/monitoring.py`). An alert is raised when:

- a curated table's row count changes by more than **10 %**;
- a rule that passed now **fails**;
- a rule's failure rate rises by more than **1 percentage point**.

Alerts appear in the manifest (`drift_alerts`), `quality_drift.json`, and `drift_alert_count` in `run_history.csv`.

## 3. Failure alerts

- **Data Factory:** alert JSON in `audit/alerts/adf_<run>.json`; the run shows as Failed in Monitor with the failing activity's error.
- **Local orchestrator:** alert JSON (failed step + last 15 log lines) locally and in `audit/alerts/`; a Windows notification; an optional post to a team webhook if `ALERT_WEBHOOK_URL` is set; non-zero exit code.
- **Warehouse:** every load is in `dw.LoadAudit`; a failed load leaves no row and no partial data.
- **Cost:** budget emails at 10/50/80/100 % of 50 USD plus a forecast alert, on the resource group and the subscription (`azure/setup_budget.ps1`).

## 4. Security

### Controls

| Control | Implementation | Verified by |
|---|---|---|
| No secrets in the repository | Entra ID everywhere (`az login`, managed identities); `.env` ignored | Code review |
| Encryption in transit | HTTPS only, TLS 1.2 minimum (storage and SQL) | S1.1, S1.2 |
| No anonymous access | `allowBlobPublicAccess = false` | S1.3, S2.1, S2.2 |
| Least privilege per zone | Roles scoped to individual containers | S3.x |
| Immutable raw zone | No process writes to `raw`; the pipeline job and Spark identities are Reader there | Role assignments |
| SQL authentication | Entra ID only; no SQL logins or passwords | Server setting |
| SQL authorisation | Analysts: SELECT on `rpt` only (`analyst_reader`). Data Factory: write `stg`, execute the swap procedure | `sql/10` |
| SQL network | Firewall: team IPs + Azure services (needed by Data Factory) | Server firewall |
| Audit trail | Runs, rules, quarantine, drift, alerts and loads kept with run IDs | `audit` container, `dw.LoadAudit` |

### Identities

| Identity | Storage | SQL | Other |
|---|---|---|---|
| Team account | Read and write (development runs, sync, loader) | Entra admin of the server | Administers the resources |
| Pipeline job managed identity | Reader on `raw`; Contributor on `processed`, `curated`, `audit` | none | AcrPull on the registry |
| Replay job managed identity | Reader on `source`; Contributor on `raw` (its only writer) | none | AcrPull on the registry |
| Data Factory managed identity | Reader on `curated`; Contributor on `audit` | `stg` write, execute swap | Container Apps Jobs Operator on the job; Contributor on the Databricks workspace |
| Databricks access connector | Reader on `raw`; Contributor on `processed`, `curated`, `audit` | none | Used once the Unity Catalog credential exists |
| Analyst | Reader on `curated` only | `analyst_reader` | none |

### Security tests (`scripts/security_test.py`, 13/13 pass)

| ID | Check | Expected |
|---|---|---|
| S1.1–S1.4 | HTTPS only, TLS 1.2, anonymous access disabled, ADLS Gen2 | Configured |
| S2.1–S2.2 | Anonymous read and list of curated | 401 |
| S3.1–S3.2 | Read-only analyst credential: list and read curated | 200 |
| S3.3–S3.4 | Same credential: write and delete in curated | 403 |
| S3.5–S3.7 | Same credential: list raw, processed, audit | 403 |

The analyst credential is a 1-hour read+list user-delegation SAS on `curated`, signed with Entra ID. Write and delete probes use dedicated probe blobs, never real data. Results: `reports/security/`.

### Testing with a real second account

1. The second account runs `az ad signed-in-user show --query id -o tsv` and sends the ID.
2. The admin runs `.\azure\configure_analyst_acl.ps1 -AnalystObjectId <id> -PrincipalType User` and waits about 5 minutes.
3. The second account runs `.\.venv\Scripts\python.exe scripts\security_test.py --analyst`.

For a service principal instead, set `ANALYST_SP_TENANT_ID`, `ANALYST_SP_CLIENT_ID` and `ANALYST_SP_CLIENT_SECRET` in the shell; block S6 repeats the matrix with its token.

### Known trade-off

Allowing Azure services through the SQL firewall opens the network layer to all of Azure; login still requires an Entra identity with a database user. A private endpoint would close it at extra cost.
