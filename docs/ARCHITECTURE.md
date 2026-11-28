# Architecture

This describes the platform **as built and deployed** (28 Nov 2026). The original Synapse design is kept in [`archive/synapse_design/`](../archive/synapse_design); why it changed is explained in [DELIVERY_STATUS.md](DELIVERY_STATUS.md).

## Data flow

```mermaid
flowchart LR
  subgraph Source
    A[Olist archive.zip<br/>9 CSV files]
  end
  subgraph ADLS Gen2: depiretaildata2026
    R[(raw)]
    PR[(processed)]
    C[(curated)]
    AU[(audit)]
  end
  subgraph Compute
    P[Python reference pipeline<br/>src/retail_dwh]
    S[Databricks notebooks<br/>NB_01–NB_03]
  end
  subgraph Azure SQL: sqldb-depi-retail
    STG[stg tables]
    DW[dw star schema]
    RPT[rpt views]
  end
  A -->|upload_raw.ps1, once| R
  A --> P
  P -->|sync_lake_to_adls.ps1| PR
  P --> C
  P --> AU
  R -. lake access pending .-> S
  S -. same rules and model .-> C
  C -->|Data Factory copy| STG
  STG -->|usp_swap_from_staging| DW
  DW --> RPT
  RPT --> U[Analysts]
  C -->|DuckDB, Entra ID| U
```

## Components

| Component | Implementation | Runs where |
|---|---|---|
| Raw ingestion | `azure/upload_raw.ps1` (one-time, SHA256-verified) | Team PC → ADLS |
| Processing, quality, star schema | `src/retail_dwh` (pandas) | Team PC |
| Lake sync | `azure/sync_lake_to_adls.ps1` (gated by the run manifest, MD5-incremental) | Team PC → ADLS |
| Cloud validation | `scripts/validate_azure_curated.py` (18 checks) | Reads ADLS |
| Warehouse load | Data Factory `PL_Retail_EndToEnd` (or `scripts/load_warehouse.py`) | Azure |
| Warehouse | Azure SQL Database serverless, schemas `dw`, `rpt`, `stg` | Azure |
| Analytics | `sql/11` on the warehouse; `sql/09` with DuckDB over ADLS | Azure SQL / team PC |
| Spark processing | `databricks/notebooks` (Delta, partitioned, Z-ordered) | Azure Databricks (blocked) |
| Orchestration | Data Factory (warehouse load); `scripts/orchestrate.py` (full cycle from the PC) | Azure / team PC |
| Monitoring | run, rule and drift history; `dw.LoadAudit`; Data Factory Monitor; alert files | Lake `audit`, SQL, Azure |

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
| Budgets (50 USD) | resource group and subscription | n/a |

The subscription only allows austriaeast, belgiumcentral, denmarkeast, spaincentral and uaenorth. UAE North refuses new SQL servers, so SQL is in Spain Central; Databricks is offered only in UAE North.

## Lake layout

| Container | Path | Content |
|---|---|---|
| `raw` | `<original file>.csv` | The 9 source files, never modified |
| `processed` | `<entity>/data.parquet` | Cleaned and typed entities (Python pipeline) |
| `processed` | `delta/<entity>/` | Delta tables written by NB_01 (once Spark runs) |
| `curated` | `<table>/data.parquet` | `dim_product`, `dim_customer`, `dim_store`, `dim_date`, `fact_sales` |
| `curated` | `delta/<table>/` | Delta star schema written by NB_02 (fact partitioned by year, month) |
| `audit` | `reports/`, `runs/`, `quarantine/`, `state/`, `latest/` | Pipeline evidence synced from the PC |
| `audit` | `orchestration/`, `alerts/` | Local orchestrator logs and failure alerts |
| `audit` | `adf/runs/`, `alerts/adf_*.json` | Data Factory success records and failure alerts |
| `audit` | `databricks/` | Spark quality results, quarantine and counts (once Spark runs) |

## Data model

Star schema at **one row per order line** (`order_id + order_item_id`): Fact Sales with Dim Product, Dim Customer, Dim Store (seller) and Dim Date. See [DATA_DICTIONARY.md](DATA_DICTIONARY.md) and [STAR_SCHEMA.mmd](STAR_SCHEMA.mmd).

- `sales_amount` = item price; `freight_value` is separate.
- Payments are never joined to the fact; they are compared with item totals at order level.
- Surrogate keys are stable across runs; Dim Date is generated for the purchase-date range.

## Identities and access

| Identity | Access |
|---|---|
| Team account (`az login`) | Runs the pipeline, sync, loader and tests; administers resources |
| Data Factory managed identity | Read `curated`; write `audit`; SQL: write `stg`, execute the swap procedure; run Databricks notebooks |
| Databricks access connector | Read `raw`; write `processed`, `curated`, `audit` |
| Analyst | Read `curated` only (container-scoped role); SQL role `analyst_reader` on `rpt` |

No keys or passwords are stored anywhere. Details: [MONITORING_AND_SECURITY.md](MONITORING_AND_SECURITY.md).

## Diagram files

- [`architecture.drawio`](architecture.drawio): editable diagram of the deployed architecture.
- The Project Guide ([PROJECT_GUIDE.html](PROJECT_GUIDE.html)) contains the same diagram with status annotations.
