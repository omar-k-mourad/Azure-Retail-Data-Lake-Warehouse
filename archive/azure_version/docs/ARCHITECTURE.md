# Architecture

This describes the platform **as built and deployed** (1 Dec 2026). The whole flow runs in Azure and starts on its own when the shop's daily extract lands in `raw`; the team PC is only used for development. Since Olist is a historical dataset, a replay job plays the shop: it releases the history one day at a time (see [Simulated live feed](#simulated-live-feed)). The original Synapse design is kept in [`archive/synapse_design/`](../archive/synapse_design); why it changed is explained in [DELIVERY_STATUS.md](DELIVERY_STATUS.md).

## Data flow

```mermaid
flowchart LR
  SRC[(source<br/>shop system: full Olist)] --> RP[Replay job<br/>caj-depi-retail-replay]
  RP -->|extracts/day/ + _ready.json| R
  R -. BlobCreated _ready.json .-> T([ADF event trigger<br/>+ daily 02:00 UTC])
  T --> F
  subgraph Data Factory: PL_Retail_EndToEnd
    F[start job, wait,<br/>check status]
    L[copy + swap<br/>only if curated changed]
  end
  subgraph ADLS Gen2: depiretaildata2026
    R[(raw<br/>append-only)]
    PR[(processed)]
    C[(curated)]
    AU[(audit)]
  end
  subgraph Container Apps job: caj-depi-retail-pipeline
    P[retail-dwh run-lake<br/>clean · 38 DQ rules · star schema]
  end
  subgraph Azure SQL: sqldb-depi-retail
    STG[stg tables]
    DW[dw star schema]
    RPT[rpt views]
  end
  F --> P
  R --> P
  P --> PR
  P --> C
  P --> AU
  F --> L
  C --> L
  L --> STG
  STG -->|usp_swap_from_staging| DW
  DW --> RPT
  RPT --> U[Analysts]
  S[Databricks notebooks<br/>NB_01–NB_03] -. lake access pending .-> C
  P -. logs .-> LA[(Log Analytics)]
  F -. run history .-> LA
```

The pipeline code is the same in both places it can run. `src/retail_dwh/lake.py` hides where files live: a local folder (`data/lake`, used by the tests and `run_local.ps1`) or the ADLS containers (used by the cloud job, through the job's managed identity). Nothing is downloaded to disk in the cloud: files are streamed into memory and written straight back.

## Simulated live feed

Olist ends in 2018, so nothing new would ever arrive. To run the platform as it would run for a live shop:

- The full dataset sits in the `source` container, which stands for the shop's own system. Only the replay job reads it.
- The base extract holds the history up to **31 Jul 2018** (about 105,400 fact rows). August 2018 (about 6,500 orders) is held back.
- `azure/replay_next_day.ps1` starts the replay job (`retail-dwh replay`, same image as the pipeline). It writes the next day as a **full daily extract** to `raw/extracts/<YYYY-MM-DD>/`: the tables as they stood at the end of that day, then `_ready.json` with the day's numbers.
- "As they stood" means no future facts. Orders appear on their purchase day, and their approval, shipping and delivery appear on the days they happened, with the status rolled back to match. Reviews appear when written. Customers, products and sellers appear with their first order. Geolocation and the category translation are reference data, delivered once in the base extract.
- `_ready.json` fires the Data Factory storage event trigger `TR_Raw_Extract_Ready`, which runs the pipeline. The job reads, for each file, the newest extract that has a `_ready.json`, so a half-written extract is never read.
- Earlier extracts are never changed, so `raw` stays append-only. The 9 original files at the top of `raw` are kept as the original landing; they are read only while no extract exists.

Check: an extract dated after the last activity (29 Oct 2018) reproduces the full archive. All 5 curated tables are identical to a run on `archive.zip`.

## Components

| Component | Implementation | Runs where |
|---|---|---|
| Raw ingestion | `azure/upload_raw.ps1` (one-time, SHA256-verified) | Team PC → ADLS |
| Simulated shop feed | `src/retail_dwh/replay.py`, command `retail-dwh replay`, started by `azure/replay_next_day.ps1` | Azure Container Apps job `caj-depi-retail-replay` |
| Processing, quality, star schema | `src/retail_dwh` (pandas), image `retail-pipeline`, command `retail-dwh run-lake` | Azure Container Apps job (1 vCPU, 2 GiB, serverless) |
| Scheduling and orchestration | Data Factory `PL_Retail_EndToEnd` (concurrency 1) + triggers `TR_Raw_Extract_Ready` (extract landed) and `TR_Daily_0200_UTC` (safety net) | Azure |
| Cloud validation | `scripts/validate_azure_curated.py` (18 checks) | Reads ADLS |
| Warehouse load | Data Factory, inside the same pipeline, only when curated changed (or `scripts/load_warehouse.py`) | Azure |
| Development cycle | `run_local.ps1`, `scripts/orchestrate.py`, `azure/sync_lake_to_adls.ps1` | Team PC |
| Warehouse | Azure SQL Database serverless, schemas `dw`, `rpt`, `stg` | Azure |
| Analytics | `sql/11` on the warehouse; `sql/09` with DuckDB over ADLS | Azure SQL / team PC |
| Spark processing | `databricks/notebooks` (Delta, partitioned, Z-ordered) | Azure Databricks (blocked) |
| Monitoring | Log Analytics `log-depi-retail` (job console logs + Data Factory runs); run, rule and drift history in `audit`; `dw.LoadAudit`; alert blobs | Azure |

## Azure resources

| Resource | Name | Region |
|---|---|---|
| Resource group | `rg-depi-retail-dev` | n/a |
| Storage account (ADLS Gen2) | `depiretaildata2026` | UAE North |
| Data Factory | `adf-depi-retail-2026` | UAE North |
| SQL server (Entra ID only) | `sql-depi-retail-2026` | Spain Central |
| SQL database (serverless GP_S_Gen5_1, auto-pause 15 min) | `sqldb-depi-retail` | Spain Central |
| Databricks workspace (Premium, no NAT gateway) | `dbw-depi-retail` | UAE North |
| Databricks access connector | `dbac-depi-retail` | UAE North |
| Container registry (Basic, no admin user) | `acrdepiretail2026` | UAE North |
| Container Apps environment (WorkloadProfiles, Consumption profile only) | `cae-depi-retail` | UAE North |
| Container Apps job (manual trigger, started by Data Factory) | `caj-depi-retail-pipeline` | UAE North |
| Container Apps job (manual trigger, the simulated shop) | `caj-depi-retail-replay` | UAE North |
| Log Analytics workspace (30-day retention) | `log-depi-retail` | UAE North |
| Budgets (50 USD) | resource group and subscription | n/a |

The subscription only allows austriaeast, belgiumcentral, denmarkeast, spaincentral and uaenorth. UAE North refuses new SQL servers, so SQL is in Spain Central; Databricks is offered only in UAE North. The subscription also refuses ACR Tasks (`az acr build`), so the image is built with Docker in WSL and pushed by `azure/deploy_pipeline_job.ps1`.

## Lake layout

| Container | Path | Content |
|---|---|---|
| `source` | `<original file>.csv` | The full Olist dataset: the simulated shop's system, read only by the replay job |
| `raw` | `<original file>.csv` | The 9 original source files, never modified |
| `raw` | `extracts/<YYYY-MM-DD>/<original file>.csv`, `_ready.json` | Full daily extracts from the replay; append-only |
| `processed` | `<entity>/data.parquet` | Cleaned and typed entities (Python pipeline job) |
| `processed` | `delta/<entity>/` | Delta tables written by NB_01 (once Spark runs) |
| `curated` | `<table>/data.parquet` | `dim_product`, `dim_customer`, `dim_store`, `dim_date`, `fact_sales` |
| `curated` | `delta/<table>/` | Delta star schema written by NB_02 (fact partitioned by year, month) |
| `audit` | `reports/`, `runs/`, `quarantine/`, `state/`, `latest/` | Pipeline evidence written by the job (`latest/run_manifest.json` is the newest run) |
| `audit` | `adf/runs/`, `alerts/adf_*.json`, `adf/last_warehouse_load.json` | Data Factory success records, failure alerts, and the curated run last loaded into SQL |
| `audit` | `orchestration/`, `alerts/` | Logs and alerts from the PC orchestrator (development) |
| `audit` | `databricks/` | Spark quality results, quarantine and counts (once Spark runs) |

## Data model

Star schema at **one row per order line** (`order_id + order_item_id`): Fact Sales with Dim Product, Dim Customer, Dim Store (seller) and Dim Date. See [DATA_DICTIONARY.md](DATA_DICTIONARY.md) and [STAR_SCHEMA.mmd](STAR_SCHEMA.mmd).

- `sales_amount` = item price; `freight_value` is separate.
- Payments are never joined to the fact; they are compared with item totals at order level.
- Surrogate keys are stable across runs; Dim Date is generated for the purchase-date range.

## Identities and access

| Identity | Access |
|---|---|
| Team account (`az login`) | Development runs, deployment and tests; administers resources |
| Pipeline job managed identity | Read `raw` only; write `processed`, `curated`, `audit`; pull its image (AcrPull). No SQL access |
| Replay job managed identity | Read `source`; write `raw` (the only writer); pull its image. Nothing else |
| Data Factory managed identity | Start and read the pipeline job (Container Apps Jobs Operator); read `curated`; write `audit`; SQL: write `stg`, execute the swap procedure; run Databricks notebooks |
| Databricks access connector | Read `raw`; write `processed`, `curated`, `audit` |
| Analyst | Read `curated` only (container-scoped role); SQL role `analyst_reader` on `rpt` |

No keys or passwords are stored anywhere. Details: [MONITORING_AND_SECURITY.md](MONITORING_AND_SECURITY.md).

## Diagram files

- [`architecture.drawio`](architecture.drawio): editable diagram of the deployed architecture.
- The Project Guide ([PROJECT_GUIDE.html](PROJECT_GUIDE.html)) contains the same diagram with status annotations.
