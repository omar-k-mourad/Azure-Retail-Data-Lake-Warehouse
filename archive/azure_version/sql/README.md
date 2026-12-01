# sql

| File | Engine | Purpose | Run by |
|---|---|---|---|
| `09_analytics_duckdb.sql` | DuckDB | The 14 analytical queries over the curated star schema (local files or ADLS) | `scripts/run_analytics.py --source local\|azure` |
| `10_azure_sql_warehouse.sql` | Azure SQL (T-SQL) | Warehouse DDL: `dw` tables with keys and a columnstore fact, `dw.LoadAudit`, `rpt` views, `analyst_reader` role, `stg` tables and `dw.usp_swap_from_staging` | `scripts/load_warehouse.py` (idempotent; safe to re-run) |
| `11_warehouse_analytics_tsql.sql` | Azure SQL (T-SQL) | The same 14 queries against `dw.*` | `scripts/run_analytics.py --source warehouse` |

Each file separates statements with lines containing only `GO` (T-SQL) or `-- name: <query id>` markers (queries), which the runners use to split and label them.

The numbering starts at 09 because files 01–08 were written for the original Synapse design (serverless views, dedicated pool). They are kept in [`archive/synapse_design/sql/`](../archive/synapse_design/sql).

## Warehouse objects at a glance

```
dw.DimDate, dw.DimProduct, dw.DimCustomer, dw.DimStore   surrogate PK + unique natural key
dw.FactSales                                             PK (order_id, order_item_id), 4 enforced FKs, clustered columnstore
dw.LoadAudit                                             one row per load
rpt.vw_sales_detail, vw_monthly_sales_by_store_category, vw_customer_purchase_history, vw_top_performers
stg.*                                                    loose types; filled by Data Factory or the Python loader
dw.usp_swap_from_staging                                 converts types and replaces dw.* in one transaction
```
