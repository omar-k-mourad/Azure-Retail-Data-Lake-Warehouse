# Azure analytics on a student subscription: substitutes and how they differ

## Why substitutes

Creating a Synapse workspace failed on the Azure for Students subscription (region eligibility in Spain Central, SQL provisioning in UAE North). The remaining credit is 100 USD, so the team does not retry random regions or provision paid compute. The Synapse assets (`synapse/`, `sql/01`–`08`, `azure/main.bicep`) are kept as the **target-platform design**. The substitutes below are what actually runs.

| Requirement | Target service (designed) | Substitute that runs today | Cost |
|---|---|---|---|
| SQL over curated files | Synapse Serverless SQL (`OPENROWSET`, `sql/04`) | **DuckDB** reading `az://curated/...` **directly from ADLS Gen2** with the signed-in Entra ID identity (`scripts/run_analytics.py --source azure`) | 0 (local compute; storage reads only) |
| Spark transformation | Synapse Spark notebooks (`synapse/notebooks/`) | Python/pandas pipeline (`src/retail_dwh`), with the same rules, grain and outputs. The PySpark notebook sources in `synapse/notebooks/source/` are the target implementation; they have not been run in Azure | 0 |
| Orchestration | Synapse Pipeline `PL_Retail_EndToEnd` | `scripts/orchestrate.py` (5 steps, logs, alerts, history in `audit`) | 0 |
| Warehouse tables | Dedicated SQL Pool (`sql/02`, `sql/05`) | Curated Parquet star schema in ADLS, queried in place | 0 |
| Monitor run history | Synapse Monitor hub | `reports/orchestration/orchestration_history.csv` + `audit/orchestration/` | 0 |

### What is genuinely different (state this in the presentation)

- **Compute location.** Queries execute on the team's machine, not in Azure. Only the **data** is read from Azure, over HTTPS with Entra ID authentication. This is "SQL over the lake", but not a managed serverless pool.
- **Performance depends on the network.** Query timings against ADLS include downloading Parquet over the team's internet connection. Synapse Serverless runs next to the storage and would avoid that.
- **No shared SQL endpoint.** Analysts cannot connect Power BI or SSMS to a SQL endpoint. Access control for analysts is enforced at the storage layer (container-scoped RBAC / read-only SAS; see MONITORING_AND_SECURITY.md).
- **Single-node engine.** DuckDB and pandas are single-node. This is fine for Olist (~1.5M rows in total) but not a substitute for Spark at TB scale.

### Migration path if a Synapse-enabled subscription becomes available

1. Deploy `azure/main.bicep` with `deployDedicatedSqlPool=false`. The Spark pool auto-pauses.
2. Run `sql/04_serverless_curated_views.sql`. It points at the same `curated/<table>/data.parquet` paths, so no data movement is needed.
3. `sql/03_analytical_queries.sql` holds the T-SQL versions of the queries.
4. Import `synapse/pipelines/PL_Retail_EndToEnd.json`.

## Query suite (`sql/09_analytics_duckdb.sql`)

The suite has 14 queries: monthly revenue with MoM growth (window `LAG`), top categories with revenue share, revenue by state, seller ranking (`RANK`), seller Pareto by decile (`NTILE`), order-status mix, freight-to-price ratio, repeat-customer rate, basket size / AOV / median, weekday pattern, quarterly top-5 categories, same-state vs cross-state sales, price bands, and cumulative revenue.

Revenue = item `sales_amount` (price). Freight is reported separately. Canceled and unavailable orders are excluded from revenue KPIs.

## Performance results

The target is **≥ 90% of queries under 10 s**. Evidence is in `reports/analytics/<source>_<timestamp>/timings.csv` and `summary.json`.

| Source | Queries OK | Within 10 s | Max cold | Notes |
|---|---:|---:|---:|---|
| Local curated Parquet | 14/14 | 100% | 1.6 s | warm queries 0.03–0.35 s |
| **ADLS Gen2 (`az://curated`)** | **14/14** | **100%** | **9.7 s** | each query re-reads Parquet over HTTPS; warm 2–4 s; network bound |

## Selected findings (from the ADLS run)

- The top revenue categories are health_beauty (9.3%), watches_gifts (8.9%) and bed_bath_table (7.7%).
- **Seller concentration:** the top 10% of sellers (306) produce **67.5%** of item revenue.
- **Repeat purchase is rare:** only **3.05%** of 95,420 unique customers placed more than one order.
- Average order value is 137.42 BRL in items (160.24 with freight). The median is 86.90 BRL and the average is 1.14 items per order.
