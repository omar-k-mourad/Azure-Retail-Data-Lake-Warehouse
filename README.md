# DEPI Cloud Retail Data Platform

A batch data platform for retail analytics on Azure, built for the DEPI Data Engineering graduation project (Phase 1 Documentation v1.1). It takes the Olist Brazilian e-commerce dataset (9 CSV files) from an immutable raw zone in Azure Data Lake Storage Gen2 to a star schema in an Azure SQL warehouse, with data-quality gates, monitoring and least-privilege security along the way.

**Status (28 Nov 2026):** working end to end in Azure. Data Factory loads the warehouse (3/3 consecutive successful runs plus a handled-failure demo). The Databricks Spark notebooks are written but cannot yet read the lake (see [docs/DELIVERY_STATUS.md](docs/DELIVERY_STATUS.md)).

```mermaid
flowchart LR
  A[Olist archive<br/>9 CSV files] --> R[(ADLS raw<br/>immutable)]
  R --> P[Python reference pipeline<br/>clean · 38 DQ rules · star schema]
  P --> PR[(ADLS processed)]
  P --> C[(ADLS curated<br/>star schema)]
  P --> AU[(ADLS audit<br/>runs · quarantine · alerts)]
  C --> F[Azure Data Factory<br/>copy + atomic swap]
  F --> W[(Azure SQL warehouse<br/>dw · rpt · stg)]
  W --> Q[Analysts · 14 queries]
  C --> D[DuckDB over ADLS]
  R -. blocked: lake access .-> S[Databricks notebooks<br/>NB_01–NB_03]
```

## Key results

| Area | Result | Evidence |
|---|---|---|
| Fact Sales | 112,650 rows at order-line grain; 0 rejected | `data/lake/reports/reconciliation.json` |
| Data quality | 38 rules; 0 CRITICAL/HIGH failures; 223 rows flagged by 4 WARN rules | `data/lake/reports/quality_results.csv` |
| Curated layer in Azure | 18/18 grain, key and orphan checks | `reports/azure_validation/` |
| Warehouse | 11/11 checks; total sales 13,591,643.70 = curated | `reports/warehouse/` |
| Orchestration | Data Factory 3/3 successful runs + failure demo; local orchestrator 3/3 | `reports/adf/`, `reports/orchestration/` |
| Analytics | 14 queries; all under 0.65 s on the warehouse, under 10 s over ADLS | `reports/analytics/` |
| Security | 13/13 positive and negative access tests | `reports/security/` |
| Tests | 24/24 pass | `pytest -q` |

## Repository layout

| Path | Contents |
|---|---|
| [`src/retail_dwh/`](src/retail_dwh) | The reference pipeline: CLI, ingestion, profiling, cleaning, quality engine, star schema, monitoring |
| [`tests/`](tests) | 24 pytest tests |
| [`config/`](config) | `data_quality_rules.yaml`, the readable catalogue of the 38 rules |
| [`scripts/`](scripts) | Orchestrator, Azure validation, warehouse loader, analytics runner, security tests, Data Factory and Databricks runners ([README](scripts/README.md)) |
| [`sql/`](sql) | Analytics queries (DuckDB and T-SQL) and the Azure SQL warehouse DDL ([README](sql/README.md)) |
| [`adf/`](adf) | Data Factory pipelines, linked services and datasets as deployed ([README](adf/README.md)) |
| [`databricks/`](databricks) | PySpark notebooks NB_01–NB_03 ([README](databricks/README.md)) |
| [`azure/`](azure) | PowerShell for raw upload, lake sync, budgets and analyst access ([README](azure/README.md)) |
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

Expected: status `SUCCESS`, 112,650 fact rows, 24 tests passed, 14 queries OK. Running the pipeline again without `--force` gives `SKIPPED_NO_CHANGE`.

### 3. Run in Azure

```powershell
az login                                                          # choose the Azure for Students account
.\.venv\Scripts\python.exe scripts\orchestrate.py                 # pipeline → tests → sync → Azure validation → analytics
.\.venv\Scripts\python.exe scripts\run_adf_pipeline.py --runs 1   # Data Factory: lake → warehouse
.\.venv\Scripts\python.exe scripts\run_analytics.py --source warehouse
.\.venv\Scripts\python.exe scripts\security_test.py
```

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
| Synapse Spark | Azure Databricks notebooks (ready; lake access pending) + the tested Python pipeline |
| Synapse Pipelines + Monitor | Azure Data Factory + Monitor |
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
