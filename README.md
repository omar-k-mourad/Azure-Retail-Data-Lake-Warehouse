# DEPI Cloud Retail Data Platform

A batch data platform for retail analytics on Azure, built for the DEPI Data Engineering graduation project (Phase 1 Documentation v1.1). It takes the Olist Brazilian e-commerce dataset (9 CSV files) from an immutable raw zone in Azure Data Lake Storage Gen2 to a star schema in an Azure SQL warehouse, with data-quality gates, monitoring and least-privilege security along the way.

**Status (1 Dec 2026):** runs entirely in Azure, by itself. When the shop's daily extract lands in `raw`, Data Factory starts the Python pipeline as a Container Apps job that writes `processed`, `curated` and `audit` directly in ADLS, then loads the warehouse when curated changed. No PC is involved. Olist is historical, so a replay job plays the shop: the warehouse starts at 31 Jul 2018 and each replay delivers the next day of August 2018. The Databricks Spark notebooks are written but cannot yet read the lake (see [docs/DELIVERY_STATUS.md](docs/DELIVERY_STATUS.md)).

```mermaid
flowchart LR
  S0[(source<br/>shop system)] --> RJ[Replay job<br/>one day per run]
  RJ -->|daily extract| R[(ADLS raw<br/>append-only)]
  R -->|_ready.json event| T([Event trigger<br/>+ daily 02:00 UTC])
  T --> F[Azure Data Factory<br/>orchestration]
  F -->|start + wait| P[Container Apps job<br/>Python pipeline<br/>clean · 38 DQ rules · star schema]
  R --> P
  P --> PR[(ADLS processed)]
  P --> C[(ADLS curated<br/>star schema)]
  P --> AU[(ADLS audit<br/>runs · quarantine · alerts)]
  C -->|copy + atomic swap,<br/>only when changed| W[(Azure SQL warehouse<br/>dw · rpt · stg)]
  W --> Q[Analysts · 14 queries]
  C --> D[DuckDB over ADLS]
  P -. logs .-> LA[(Log Analytics)]
  F -. run history .-> LA
  R -. blocked: lake access .-> S[Databricks notebooks<br/>NB_01–NB_03]
```

## Key results

| Area | Result | Evidence |
|---|---|---|
| Fact Sales | 112,650 rows at order-line grain; 0 rejected | `data/lake/reports/reconciliation.json` |
| Data quality | 38 rules; 0 CRITICAL/HIGH failures; 223 rows flagged by 4 WARN rules | `data/lake/reports/quality_results.csv` |
| Curated layer in Azure | 18/18 grain, key and orphan checks | `reports/azure_validation/` |
| Warehouse | 11/11 checks; total sales 13,591,643.70 = curated | `reports/warehouse/` |
| Orchestration | Whole flow in Azure on a daily schedule (Data Factory + Container Apps job); first load 246 s, unchanged-data run 84 s with the load skipped; copy-failure and job-failure tests both alert and keep the warehouse | `reports/adf/`, `audit/adf/`, Log Analytics |
| Cloud processing | Same output as the local pipeline: identical curated content hash, 0 rows changed, 14 s per run | `audit/runs/` |
| Analytics | 14 queries; all under 0.65 s on the warehouse, under 10 s over ADLS | `reports/analytics/` |
| Security | 13/13 positive and negative access tests | `reports/security/` |
| Simulated live feed | Base extract (history to 31 Jul 2018) + one day per replay; an extract after the last day reproduces the full archive exactly | `raw/extracts/`, `audit/runs/` |
| Tests | 28/28 pass | `pytest -q` |

## Repository layout

| Path | Contents |
|---|---|
| [`src/retail_dwh/`](src/retail_dwh) | The reference pipeline: CLI, ingestion, profiling, cleaning, quality engine, star schema, monitoring |
| [`tests/`](tests) | 28 pytest tests |
| [`config/`](config) | `data_quality_rules.yaml`, the readable catalogue of the 38 rules |
| [`scripts/`](scripts) | Orchestrator, Azure validation, warehouse loader, analytics runner, security tests, Data Factory and Databricks runners ([README](scripts/README.md)) |
| [`sql/`](sql) | Analytics queries (DuckDB and T-SQL) and the Azure SQL warehouse DDL ([README](sql/README.md)) |
| [`adf/`](adf) | Data Factory pipelines, linked services, datasets and the daily trigger as deployed ([README](adf/README.md)) |
| [`fabric/`](fabric) | The same platform on Microsoft Fabric: lakehouse, two notebooks, a pipeline, SQL views, Power BI; set up on the website ([README](fabric/README.md)) |
| [`Dockerfile`](Dockerfile) | Image of the pipeline job (`retail-dwh run-lake`) |
| [`databricks/`](databricks) | PySpark notebooks NB_01–NB_03 ([README](databricks/README.md)) |
| [`azure/`](azure) | PowerShell for deployment of the cloud job, raw upload, lake sync, budgets and analyst access ([README](azure/README.md)) |
| [`docs/`](docs) | Architecture, data dictionary, quality, operations, security, requirements traceability, status ([index](docs/README.md)) |
| [`reports/`](reports) | Evidence from Azure runs ([README](reports/README.md)) |
| [`data/`](data) | Source archive and the local copy of the lake (not committed) ([README](data/README.md)) |
| [`archive/`](archive) | The original Synapse design and superseded documents, kept for reference ([README](archive/README.md)) |

## Quick start

Requirements: Windows with PowerShell, Python 3.11, and the Olist archive at `data\source\archive.zip`. The cloud steps also need the Azure CLI (`winget install -e --id Microsoft.AzureCLI`) and access to the project's Azure for Students subscription.

### 1. Set up once

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,analytics]" mssql-python azure-identity
```

A virtual environment only works on the machine that created it. If `.venv` was copied from another PC, delete it and create it again.

### 2. Run locally (no Azure)

```powershell
.\run_local.ps1                                   # install, run the pipeline, run the tests
.\.venv\Scripts\python.exe scripts\run_analytics.py --source local
```

Expected: status `SUCCESS`, 112,650 fact rows, 28 tests passed, 14 queries OK. Running the pipeline again without `--force` gives `SKIPPED_NO_CHANGE`.

### 3. Run in Azure

The platform runs by itself whenever a daily extract lands, and every day at 02:00 UTC. To deliver the next day of data and watch the platform react, or to run it now:

```powershell
az login                                                          # choose the Azure for Students account
.\azure\replay_next_day.ps1                                       # the shop delivers the next day → pipeline starts on its own
.\azure\replay_next_day.ps1 -Reset                                # back to 31 Jul 2018 (rehearsals)
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py            # job (raw → curated in ADLS) → warehouse load if changed
.\.venv\Scripts\python.exe scripts\run_analytics.py --source warehouse
.\.venv\Scripts\python.exe scripts\security_test.py
```

To deploy a code change: `.\azure\deploy_pipeline_job.ps1` (builds the image with Docker in WSL; see [azure/README.md](azure/README.md)).

Full procedures, failure handling and the demo checklist are in [docs/OPERATIONS_RUNBOOK.md](docs/OPERATIONS_RUNBOOK.md).

## Modelling decisions

1. Fact Sales grain is **one row per `order_id + order_item_id`**.
2. `sales_amount` is the item price; `freight_value` is kept separate.
3. Olist has sellers, not physical stores, so **Dim Store is a seller dimension**. State this limitation in the presentation.
4. Payments are **not** joined to the fact (an order can have several items and several payments). They are compared with item totals at order level in a diagnostic report.
5. Surrogate keys are **stable across runs**: existing members keep their key, new members get max + 1.
6. Optional lifecycle dates and missing product attributes are not treated as errors.

Details: [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Platform substitutions

The Phase 1 plan used Azure Synapse Analytics. The Azure for Students subscription refuses Synapse in every allowed region, so each Synapse service was replaced by its closest allowed equivalent:

| Planned | Built as |
|---|---|
| Synapse Spark | The tested Python pipeline (pandas) as an Azure Container Apps job, plus Azure Databricks notebooks (ready; lake access pending) |
| Synapse Pipelines + Monitor | Azure Data Factory with a daily trigger + Monitor and Log Analytics |
| Dedicated SQL pool | Azure SQL Database, serverless |
| Serverless SQL over the lake | DuckDB reading ADLS with Entra ID |

Evidence and reasoning: [docs/DELIVERY_STATUS.md](docs/DELIVERY_STATUS.md) and the Project Guide ([docs/PROJECT_GUIDE.html](docs/PROJECT_GUIDE.html)).

## Security

- No credentials are stored in the repository. Every tool signs in with Entra ID (`az login` or managed identities).
- `.env` is ignored; `.env.example` contains resource names only.
- Storage roles are scoped to individual containers; the SQL server accepts Entra ID logins only.

See [docs/MONITORING_AND_SECURITY.md](docs/MONITORING_AND_SECURITY.md).

## Further reading

- [docs/PROJECT_GUIDE.html](docs/PROJECT_GUIDE.html): every decision and change, with the Phase 1 scorecard.
- [docs/DEPI_Repository_Guide_and_Discussion_Prep.docx](docs/DEPI_Repository_Guide_and_Discussion_Prep.docx): a detailed walkthrough of this repository with discussion questions and answers.
- [CHANGELOG.md](CHANGELOG.md): what changed and when.
