# Analytics

## Two ways to query

| Engine | Data | SQL file | Runner |
|---|---|---|---|
| Azure SQL (T-SQL) | Warehouse tables `dw.*` | [`sql/11_warehouse_analytics_tsql.sql`](../sql/11_warehouse_analytics_tsql.sql) | `scripts/run_analytics.py --source warehouse` |
| DuckDB | Curated Parquet read directly from ADLS with Entra ID | [`sql/09_analytics_duckdb.sql`](../sql/09_analytics_duckdb.sql) | `scripts/run_analytics.py --source azure` |
| DuckDB | Local curated files | same | `scripts/run_analytics.py --source local` |

DuckDB over ADLS replaces Synapse Serverless SQL (SQL over lake files without loading them). Only the data is in Azure; the engine runs on the PC. The warehouse is the shared SQL endpoint for analysts, who use the `rpt` views.

## The 14 queries

| ID | Question | SQL features |
|---|---|---|
| Q01 | Monthly revenue and month-over-month growth | `LAG` |
| Q02 | Top 10 categories by revenue, with share | window `SUM` |
| Q03 | Revenue by customer state | |
| Q04 | Top 20 sellers with rank | `RANK` |
| Q05 | Seller revenue concentration by decile (Pareto) | `NTILE` |
| Q06 | Order status distribution | |
| Q07 | Freight-to-price ratio by customer state | |
| Q08 | Repeat customer rate | `customer_unique_id` |
| Q09 | Basket size, average and median order value | median |
| Q10 | Revenue by weekday | |
| Q11 | Quarterly revenue of the top 5 categories | CTE |
| Q12 | Cross-state versus same-state sales | joins to two dimensions |
| Q13 | Price band distribution | `CASE` bands |
| Q14 | Cumulative revenue running total | running `SUM` |

Revenue = item `sales_amount` (price); freight is reported separately; canceled and unavailable orders are excluded from revenue measures.

## Business views (warehouse)

| View | Use |
|---|---|
| `rpt.vw_sales_detail` | Every order line with its date, category, customer and seller |
| `rpt.vw_monthly_sales_by_store_category` | US-01 monthly revenue by seller and category |
| `rpt.vw_customer_purchase_history` | US-02 purchase history per customer |
| `rpt.vw_top_performers` | US-03 ranked products, categories and sellers |

## Performance (target: 90 % of queries under 10 s)

| Source | OK | Within 10 s | Slowest | Evidence |
|---|---:|---:|---:|---|
| Azure SQL warehouse | 14/14 | 100 % | 0.65 s | `reports/analytics/warehouse_*` |
| ADLS Gen2 via DuckDB | 14/14 | 100 % | 9.8 s cold | `reports/analytics/azure_*` |
| Local Parquet | 14/14 | 100 % | 1.6 s cold | `reports/analytics/local_*` |

Over ADLS each query downloads Parquet over the internet, so timings depend on the network. All 14 answers are identical on DuckDB and T-SQL.

## Findings

- Health and beauty is the largest category (9.3 % of item revenue), then watches and gifts (8.9 %) and bed, bath and table (7.7 %).
- The top 10 % of sellers (306) produce 67.5 % of item revenue.
- Only 3.05 % of 95,420 unique customers ordered more than once.
- Average order: 137.42 BRL in items (160.24 with freight); median 86.90 BRL; 1.14 items per order.
