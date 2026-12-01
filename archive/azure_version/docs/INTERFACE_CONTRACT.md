# Interface contract v2

The names, paths and formats every component relies on. Change them only together with every consumer listed.

## Storage

| Item | Value |
|---|---|
| Storage account | `depiretaildata2026` (ADLS Gen2, hierarchical namespace) |
| Containers | `raw`, `processed`, `curated`, `audit` |
| Table path | `<container>/<table>/data.parquet` (one Parquet file per table, replaced as a whole) |
| Delta path (Spark) | `<container>/delta/<table>/` |

Consumers of the table path: `azure/sync_lake_to_adls.ps1`, `scripts/validate_azure_curated.py`, `scripts/run_analytics.py`, `scripts/load_warehouse.py`, Data Factory dataset `DS_CuratedParquet`, `databricks/notebooks/NB_02`, `NB_03`.

## Entities

| Entity | Source file | Primary key |
|---|---|---|
| customers | `olist_customers_dataset.csv` | customer_id |
| orders | `olist_orders_dataset.csv` | order_id |
| order_items | `olist_order_items_dataset.csv` | order_id, order_item_id |
| payments | `olist_order_payments_dataset.csv` | order_id, payment_sequential |
| reviews | `olist_order_reviews_dataset.csv` | review_id, order_id |
| products | `olist_products_dataset.csv` | product_id |
| sellers | `olist_sellers_dataset.csv` | seller_id |
| geolocation | `olist_geolocation_dataset.csv` | none (many rows per zip prefix) |
| category_translation | `product_category_name_translation.csv` | product_category_name |

## Curated tables

`dim_product`, `dim_customer`, `dim_store` (seller), `dim_date`, `fact_sales`. Columns and types: [DATA_DICTIONARY.md](DATA_DICTIONARY.md). Fact grain: one row per `order_id + order_item_id`.

## Warehouse

| Schema | Objects |
|---|---|
| `stg` | `DimDate`, `DimProduct`, `DimCustomer`, `DimStore`, `FactSales`: same column order as the curated Parquet, loose types. `stg.DimDate.full_date` is BIGINT (nanoseconds since 1970) |
| `dw` | Same tables with final types, primary and foreign keys; `LoadAudit` |
| `rpt` | `vw_sales_detail`, `vw_monthly_sales_by_store_category`, `vw_customer_purchase_history`, `vw_top_performers` |
| Procedure | `dw.usp_swap_from_staging @pipeline_run_id, @source` |

## Run metadata

| Item | Format |
|---|---|
| Pipeline run ID | `YYYYMMDDTHHMMSSZ_<8 hex>`, e.g. `20261127T230247Z_7228eb5f` |
| Run manifest | `runs/<run_id>/run_manifest.json` and `run_manifest.json` (latest) |
| Status values | `SUCCESS`, `SUCCESS_WITH_WARNINGS`, `SKIPPED_NO_CHANGE`, `FAILED_QUALITY`, `FAILED_ERROR` |
| CLI exit codes | 0 OK, 1 error, 2 failed quality |
| Quarantine columns | original columns + `dq_run_id`, `dq_entity`, `dq_rule_id`, `dq_rule_name`, `dq_failure_reason`, `dq_severity`, `dq_action` (REJECTED/FLAGGED) |
| Data Factory run ID | GUID, written to `dw.LoadAudit.pipeline_run_id`, `audit/adf/runs/`, `audit/alerts/adf_<id>.json` |

## Pipeline and notebook parameters

| Component | Parameters |
|---|---|
| `PL_Retail_EndToEnd` | `storage_account` (default `depiretaildata2026`), `run_spark` (default false), `simulate_failure` (default false) |
| NB_01 | `storage_account`, `run_id`, `simulate_failure` |
| NB_02, NB_03 | `storage_account`, `run_id` |
