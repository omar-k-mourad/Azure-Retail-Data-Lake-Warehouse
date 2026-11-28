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

| Goal | Command | Expected result |
|---|---|---|
| Local pipeline + tests | `.\run_local.ps1` | `SUCCESS` (or `SKIPPED_NO_CHANGE`), 24 tests pass |
| Reprocess unchanged source | `.\.venv\Scripts\python.exe -m retail_dwh.cli run --archive .\data\source\archive.zip --output .\data\lake --force` | `SUCCESS`, identical content hashes |
| Full cloud cycle from the PC | `.\.venv\Scripts\python.exe scripts\orchestrate.py` | 5 steps `SUCCEEDED` |
| Consecutive-run evidence | `.\.venv\Scripts\python.exe scripts\orchestrate.py --runs 3 --force` | 3/3, one distinct content hash |
| Load the warehouse (Data Factory) | `.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --runs 1` | `Succeeded` in about 2 minutes |
| Load the warehouse (manual) | `.\.venv\Scripts\python.exe scripts\load_warehouse.py` | 11/11 checks pass |
| Analytics | `.\.venv\Scripts\python.exe scripts\run_analytics.py --source warehouse` (or `azure`, `local`) | 14/14 OK within SLA |
| Security tests | `.\.venv\Scripts\python.exe scripts\security_test.py` | 13/13 pass |
| Validate curated in ADLS | `.\.venv\Scripts\python.exe scripts\validate_azure_curated.py` | 18/18 pass |

The SQL database pauses after 15 idle minutes. The first connection afterwards takes about a minute; the scripts and Data Factory copies retry automatically.

## 3. Checking a run

1. **Pipeline:** `data\lake\run_manifest.json` (status, counts, drift alerts), `data\lake\reports\quality_results.csv`, `data\lake\quarantine\rejected_records.csv`, `data\lake\reports\reconciliation.json`.
2. **Data Factory:** Data Factory Studio → Monitor → Pipeline runs, or `reports\adf\adf_run_history.csv`.
3. **Warehouse:** in the Azure portal Query editor, `SELECT TOP 10 * FROM dw.LoadAudit ORDER BY load_id DESC;`
4. **Alerts:** `reports\orchestration\alerts\` locally; `alerts/` in the `audit` container.

## 4. Failure handling

| Symptom | Cause | Action |
|---|---|---|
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

- Never edit files in the `raw` container.
- Do not copy files into `curated` by hand; rerun the pipeline so the quality gate, reconciliation and history stay consistent.
- Run one pipeline at a time: curated publishing and the warehouse swap replace whole tables.
- A failed warehouse load never leaves partial data: the swap procedure is one transaction.

## 6. Demo preparation

1. The day before: run `scripts\orchestrate.py` and `scripts\run_adf_pipeline.py --runs 1`; confirm both succeed.
2. 10 minutes before: run one warehouse query so the database is awake.
3. Open in browser tabs: the storage account containers, Data Factory Monitor, the SQL Query editor, the Project Guide.
4. Have `reports\` open in the file explorer for evidence.

## 7. Cost control and teardown

- Budgets email at 10/50/80/100 % of 50 USD (resource group and subscription); re-create with `azure\setup_budget.ps1` if needed.
- Nothing runs unless triggered: SQL auto-pauses, Data Factory has no schedule, Databricks has no running cluster.
- After grading, delete the Databricks workspace, the SQL database and server, and Data Factory. Keep the storage account only if the data is still needed.

```powershell
az databricks workspace delete -g rg-depi-retail-dev -n dbw-depi-retail --yes
az datafactory delete -g rg-depi-retail-dev -n adf-depi-retail-2026 --yes
az sql server delete -g rg-depi-retail-dev -n sql-depi-retail-2026 --yes
```
