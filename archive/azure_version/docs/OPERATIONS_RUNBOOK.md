# Operations runbook

How to run, check, recover and shut down the platform. All commands run in PowerShell from the repository root. Cloud steps need `az login` with the Azure for Students account.

## 1. First-time setup on a new PC

1. Install Python 3.11 and the Azure CLI (`winget install -e --id Microsoft.AzureCLI`); open a new terminal afterwards.
2. Put the Olist archive at `data\source\archive.zip`.
3. Create the environment (delete `.venv` first if it was copied from another PC):

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,analytics]" mssql-python azure-identity
```

4. To reach the warehouse from this PC, the admin adds your IP to the SQL firewall and creates a database user for your account:

```powershell
az sql server firewall-rule create -g rg-depi-retail-dev -s sql-depi-retail-2026 -n <your-name> --start-ip-address <ip> --end-ip-address <ip>
```

## 2. Routine runs

Production runs need no command. Data Factory runs the whole platform as soon as a daily extract lands in `raw/extracts/` (trigger `TR_Raw_Extract_Ready`), and also every day at 02:00 UTC as a safety net (trigger `TR_Daily_0200_UTC`). The commands below are for on-demand runs, the replay, evidence and development.

| Goal | Command | Expected result |
|---|---|---|
| Release the next day of the shop's data (replay) | `.\azure\replay_next_day.ps1` | The day's numbers, then the pipeline it triggered ends `Succeeded` (about 4–5 min) |
| Go back to 31 Jul 2018 (rehearsals) | `.\azure\replay_next_day.ps1 -Reset` | Daily extracts removed; the triggered pipeline reloads the warehouse as of 31 Jul |
| Whole platform in Azure, now | `.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py` | `Succeeded`; about 4 min when curated changed, about 1.5 min when not |
| Reload the warehouse with unchanged data | `.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --force-warehouse-load` | `Succeeded`, warehouse `loaded` |
| Reprocess an unchanged raw zone in Azure | see [`adf/README.md`](../adf/README.md) (`FORCE_REPROCESS=true`) | `SUCCESS`, identical content hashes |
| Deploy code changes to Azure | `.\azure\deploy_pipeline_job.ps1` (needs Docker in WSL, see [`azure/README.md`](../azure/README.md)) | `Done. Image: ...` |
| Local pipeline + tests | `.\run_local.ps1` | `SUCCESS` (or `SKIPPED_NO_CHANGE`), 24 tests pass |
| Reprocess unchanged source | `.\.venv\Scripts\python.exe -m retail_dwh.cli run --archive .\data\source\archive.zip --output .\data\lake --force` | `SUCCESS`, identical content hashes |
| Development cycle from the PC | `.\.venv\Scripts\python.exe scripts\orchestrate.py` | 5 steps `SUCCEEDED` |
| Load the warehouse (manual) | `.\.venv\Scripts\python.exe scripts\load_warehouse.py` | 11/11 checks pass |
| Analytics | `.\.venv\Scripts\python.exe scripts\run_analytics.py --source warehouse` (or `azure`, `local`) | 14/14 OK within SLA |
| Security tests | `.\.venv\Scripts\python.exe scripts\security_test.py` | 13/13 pass |
| Validate curated in ADLS | `.\.venv\Scripts\python.exe scripts\validate_azure_curated.py` | 18/18 pass |

The SQL database pauses after 15 idle minutes. The first connection afterwards takes about a minute; the scripts and Data Factory copies retry automatically.

## 3. Checking a run

1. **Pipeline (Azure):** `audit/latest/run_manifest.json` (status, counts, drift alerts), `audit/reports/quality_results.csv`, `audit/quarantine/rejected_records.csv`, `audit/reports/reconciliation.json`; job output in Log Analytics (`ContainerAppConsoleLogs_CL`). Local runs write the same files under `data\lake\`.
2. **Data Factory:** Data Factory Studio → Monitor → Pipeline runs (scheduled runs show trigger `TR_Daily_0200_UTC`), Log Analytics `ADFPipelineRun`, or `reports\adf\adf_run_history.csv` for runs started by the script.
3. **Warehouse:** in the Azure portal Query editor, `SELECT TOP 10 * FROM dw.LoadAudit ORDER BY load_id DESC;`
4. **Alerts:** `reports\orchestration\alerts\` locally; `alerts/` in the `audit` container.

## 4. Failure handling

| Symptom | Cause | Action |
|---|---|---|
| Data Factory run Failed with `DEPI-PYTHON-JOB-FAILED` | The pipeline job failed: exit code 2 = CRITICAL quality failure, 1 = error | Read `audit/latest/run_manifest.json` (or the job's logs in Log Analytics). Curated and the warehouse keep the last good version. Fix the source and rerun |
| Pipeline exits with code 2 (`FAILED_QUALITY`) | A CRITICAL rule failed; nothing was published | Read `quality_results.csv` and the quarantine file; fix the source; rerun. The last good curated layer is still live |
| Pipeline exits with code 1 (`FAILED_ERROR`) | Missing archive or file, I/O error | Read the error in the manifest; fix; rerun |
| Sync uploads no data | The last run did not publish (skipped or failed) | Expected. Use `-ForceData` only for a first sync on a new machine |
| Data Factory run Failed with `DEPI-PIPELINE-FAILED` | An activity failed; the swap was skipped | Open the run in Monitor and read the failed activity's error. The warehouse still holds the previous load. Fix and rerun |
| Copy fails with "Cannot connect" / "timeout already expired" | Database resuming from pause | The copy retries; rerun if all retries failed |
| Copy fails on a type conversion | Curated schema changed | Compare the Parquet columns with the `stg` table in `sql/10`; update both together |
| `Cannot open server` from a PC | IP not in the SQL firewall | Add the IP (section 1, step 4) |
| `No Python at …` | `.venv` copied from another PC | Delete `.venv` and recreate it |
| `az` not recognised | Terminal opened before installing the CLI | Open a new terminal |

## 5. Recovery rules

- Never edit files in the `raw` container by hand. Only the replay job writes there: it adds a new `extracts/<day>/` folder, and `-Reset` removes the daily extracts (never the base extract or the original files).
- Do not copy files into `curated` by hand; rerun the pipeline so the quality gate, reconciliation and history stay consistent.
- Run one pipeline at a time: curated publishing and the warehouse swap replace whole tables.
- A failed warehouse load never leaves partial data: the swap procedure is one transaction.

## 6. Demo: a day of new data arriving

The warehouse holds the Olist history up to 31 Jul 2018. August is held back in the `source` container, which plays the shop's own system. Each replay delivers the next day as a full daily extract, and the platform reacts on its own. The first week of August:

| Day | Orders placed | Shipped | Delivered | Reviews |
|---|---|---|---|---|
| Wed 1 Aug | 311 | 296 | 258 | 388 |
| Thu 2 Aug | 302 | 248 | 309 | 319 |
| Fri 3 Aug | 314 | 402 | 305 | 298 |
| Sat 4 Aug | 245 | 8 | 89 | 326 |
| Sun 5 Aug | 276 | 0 | 9 | 100 |

Record a weekday: they show every kind of change. Rehearse as often as needed, then `-Reset` before the recording.

**Before recording (5 min)**

1. `.\azure\replay_next_day.ps1 -Reset` if earlier rehearsals released days, and wait for it to finish.
2. Open in browser tabs: storage account → Containers (`source`, `raw/extracts`, `curated`, `audit`); Data Factory Studio → Monitor; Container Apps → `caj-depi-retail-pipeline` → Execution history; SQL database → Query editor.
3. In the Query editor, run the "before" queries below so the database is awake and the numbers are on screen.

```sql
SELECT TOP 3 load_id, loaded_at_utc, source, fact_rows, total_sales FROM dw.LoadAudit ORDER BY load_id DESC;
SELECT COUNT(*) AS fact_rows, MAX(d.full_date) AS latest_sale_date
FROM dw.FactSales f JOIN dw.DimDate d ON d.date_key = f.date_key;
SELECT order_status, COUNT(DISTINCT order_id) AS orders FROM dw.FactSales GROUP BY order_status;
```

**Live**

1. `.\azure\replay_next_day.ps1`. It prints the day's numbers (orders placed, shipped, delivered, reviews) when the extract has landed.
2. Show `raw/extracts/<day>/` with its 9 files and `_ready.json`.
3. Data Factory Monitor: a new run appears, started by `TR_Raw_Extract_Ready`. Walk through the activities while it runs (about 4–5 min): job → wait → check → lookups → 5 copies → swap → record success.
4. When the script prints `Pipeline Succeeded`, rerun the three queries: a new `dw.LoadAudit` row, more fact rows, the latest sale date one day later, and orders moved from `shipped` to `delivered`.
5. Optional: `audit/latest/run_manifest.json` shows the extract it processed (`source` ends with the day), the 38 rule results and the change summary.

A failure demo is separate: `scripts\run_adf_pipeline.py --simulate-failure` (about 3.5 min) fails the fact copy on purpose; the alert lands in `audit/alerts/` and `dw.LoadAudit` keeps the previous load.

## 7. Cost control and teardown

- Budgets email at 10/50/80/100 % of 50 USD (resource group and subscription); re-create with `azure\setup_budget.ps1` if needed.
- Data Factory runs once a day. On unchanged data the job takes about a minute (inside the Container Apps free grant) and the warehouse load is skipped, so SQL stays paused. The container registry costs about 0.17 USD a day whether or not it is used. Databricks has no running cluster.
- Each replayed day stores about 65 MB in `raw/extracts/` (the base extract about 125 MB): pennies.
- To stop the automatic runs: stop both triggers (first two lines below).
- After grading, delete the Databricks workspace, the SQL database and server, and Data Factory. Keep the storage account only if the data is still needed.

```powershell
az datafactory trigger stop -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n TR_Daily_0200_UTC
az datafactory trigger stop -g rg-depi-retail-dev --factory-name adf-depi-retail-2026 -n TR_Raw_Extract_Ready
az containerapp job delete -g rg-depi-retail-dev -n caj-depi-retail-replay --yes
az containerapp job delete -g rg-depi-retail-dev -n caj-depi-retail-pipeline --yes
az containerapp env delete -g rg-depi-retail-dev -n cae-depi-retail --yes
az acr delete -n acrdepiretail2026 --yes
az databricks workspace delete -g rg-depi-retail-dev -n dbw-depi-retail --yes
az datafactory delete -g rg-depi-retail-dev -n adf-depi-retail-2026 --yes
az sql server delete -g rg-depi-retail-dev -n sql-depi-retail-2026 --yes
```
