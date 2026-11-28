# Monitoring, alerting and security

## 1. Orchestration

Two orchestrators cover different parts of the flow.

### Data Factory: `PL_Retail_EndToEnd` (lake → warehouse)

| Step | Activity | Behaviour |
|---|---|---|
| 1 | `If_Run_Spark_Notebooks` | Runs NB_01 → NB_02 → NB_03 when `run_spark = true` (off until Spark can read the lake) |
| 2 | 5 × `Copy_<Table>_to_Staging` | Parallel copies from `curated/<table>/data.parquet` to `stg.<Table>`; truncate first; retry 2 |
| 3 | `SP_Swap_Staging_Into_Warehouse` | Only if all copies succeeded; transactional replace of `dw.*`; logs `dw.LoadAudit` |
| 4a | `Record_Success` | Writes `audit/adf/runs/<run>.json` |
| 4b | `Record_Failure_Alert` → `Fail_With_Handled_Error` | Writes `audit/alerts/adf_<run>.json`, then fails the run with `DEPI-PIPELINE-FAILED` |

Trigger and follow a run: `scripts/run_adf_pipeline.py [--runs N] [--simulate-failure]`. History: `reports/adf/adf_run_history.csv` and Data Factory Monitor. Result on 28 Nov: 3/3 successful runs (110–121 s) and a handled-failure demo. Details: [`adf/README.md`](../adf/README.md).

### Local orchestrator: `scripts/orchestrate.py` (source → lake)

| # | Step | What it proves |
|---|---|---|
| 1 | `pipeline` | Raw → processed → curated, quality gate, quarantine, reconciliation, drift |
| 2 | `tests` | Full pytest suite; a failure blocks cloud publication |
| 3 | `sync` | Incremental upload to ADLS, gated by the run manifest |
| 4 | `validate_azure` | Curated re-downloaded from ADLS and validated (18 checks) |
| 5 | `analytics` | 14 queries directly over ADLS, with timings |

```powershell
.\.venv\Scripts\python.exe scripts\orchestrate.py                    # one cloud cycle
.\.venv\Scripts\python.exe scripts\orchestrate.py --runs 3 --force   # consecutive-run evidence
.\.venv\Scripts\python.exe scripts\orchestrate.py --local-only       # no Azure
```

| Evidence | Local path | In the `audit` container |
|---|---|---|
| Cycle log and step durations | `reports/orchestration/<id>/` | `orchestration/<id>/` |
| Orchestration history | `reports/orchestration/orchestration_history.csv` | `orchestration/orchestration_history.csv` |
| Pipeline run history | `data/lake/reports/run_history.csv` | `reports/run_history.csv` |
| Rule history | `data/lake/reports/quality_history.csv` | `reports/quality_history.csv` |
| Drift report | `data/lake/reports/quality_drift.json` | `reports/quality_drift.json` |
| Alerts | `reports/orchestration/alerts/ALERT_<id>.json` | `alerts/` |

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
| Immutable raw zone | No process writes to `raw`; Spark's identity is Reader there | Role assignments |
| SQL authentication | Entra ID only; no SQL logins or passwords | Server setting |
| SQL authorisation | Analysts: SELECT on `rpt` only (`analyst_reader`). Data Factory: write `stg`, execute the swap procedure | `sql/10` |
| SQL network | Firewall: team IPs + Azure services (needed by Data Factory) | Server firewall |
| Audit trail | Runs, rules, quarantine, drift, alerts and loads kept with run IDs | `audit` container, `dw.LoadAudit` |

### Identities

| Identity | Storage | SQL | Other |
|---|---|---|---|
| Team account | Read and write (runs the sync and loader) | Entra admin of the server | Administers the resources |
| Data Factory managed identity | Reader on `curated`; Contributor on `audit` | `stg` write, execute swap | Contributor on the Databricks workspace |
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
