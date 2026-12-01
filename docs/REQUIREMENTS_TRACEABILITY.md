# Requirements traceability (DEPI Phase 1 v1.1)

Where each requirement is met on the Fabric platform. "Tested" means proven by `tests/test_fabric_notebooks.py` on the real Olist data; "In Fabric" means proven by a run in the workspace.

## Functional requirements

| ID | Requirement | Implementation | Evidence |
|---|---|---|---|
| FR-01 | Raw files in the lake | The shop's nightly extracts land in `Files/raw/extracts/<day>/`; the full dataset in `Files/source` | Lakehouse `lh_retail` |
| FR-02 | Raw, processed and curated zones | `Files/raw` (CSV), `Files/processed` (Delta), curated Delta tables | [ARCHITECTURE.md](ARCHITECTURE.md#lakehouse-layout) |
| FR-03 | Raw kept unchanged | Only the shop writes `raw`; `nb_ingest` and `nb_transform` only read it | Notebook code |
| FR-04 | SQL exploration over lake files | Spark SQL over the raw CSVs | [`fabric/sql/explore_raw.sql`](../fabric/sql/explore_raw.sql) |
| FR-05 | Cleaning with PySpark | `nb_ingest`: trim, nulls, types | Tested |
| FR-06 | Columnar format | Delta (Parquet) for processed and curated | Tested |
| FR-07 | Star schema with surrogate keys | `nb_transform`: four dimensions, stable keys, Fact Sales at order-line grain | Tested: equal to the reference row for row |
| FR-08 | Generated Dim Date | Every day from first to last purchase | Tested |
| FR-09 | Views for analysts | Four `rpt` views on the SQL analytics endpoint | [`fabric/sql/rpt_views.sql`](../fabric/sql/rpt_views.sql); in Fabric |
| FR-10 | Curated data in a warehouse | The SQL analytics endpoint serves the curated Delta tables directly: no copy, always current | In Fabric |
| FR-11 | Data-quality checks, logging, quarantine | 38 rules; `dq_results`, `dq_quarantine` | Tested; [DATA_QUALITY.md](DATA_QUALITY.md) |
| FR-12 | Orchestrated pipeline | `pl_daily`: export → ingest → transform, daily schedule, retries | In Fabric |
| FR-13 | Monitoring and a handled failure | Fabric Monitor, `pipeline_runs`; a faulty delivery stops at the quality gate and nothing is published | Tested; demo in [OPERATIONS.md](OPERATIONS.md#demo) |
| FR-14 | Role-based access | Workspace roles: data team Member/Contributor, analysts Viewer or item sharing (report, SQL read) | In Fabric, with a second account |
| FR-15 | At least 10 analytical queries | 14 business questions in T-SQL | [`fabric/sql/analytics_queries.sql`](../fabric/sql/analytics_queries.sql) |
| FR-16 | Architecture diagram and documentation | Mermaid diagrams, this `docs/` folder, README files | This repository |
| FR-17 (S) | Partitioned fact table | Fact Sales partitioned by `year`, `month` | Tested |
| FR-18 (C) | Delta Lake and optimisation | Delta tables, MERGE upserts, Z-order on `product_key` | Tested |
| FR-19 (C) | Dashboard | Power BI report on the star schema (Direct Lake) | In Fabric |

## Non-functional requirements and KPIs

| ID | Target | Implementation | Evidence |
|---|---|---|---|
| NFR-01, K6 | 90 % of queries under 10 s | SQL analytics endpoint over Delta (V-Order), partitioned fact | In Fabric: the 14 queries |
| NFR-02 | At least 100,000 fact rows | 105,401 order lines at 31 Jul 2018, growing daily | Tested |
| NFR-03 | Access control, encryption, no secrets | Entra ID sign-in, workspace roles, OneLake encryption; no keys in code | [ARCHITECTURE.md](ARCHITECTURE.md#security) |
| NFR-04, K1 | Safe reruns; three consecutive runs | Checks before publishing; MERGE makes a rerun change nothing | Tested; in Fabric: three days in a row |
| NFR-05 | README usable by a teammate | Setup guide and runbook | [fabric/README.md](../fabric/README.md), [OPERATIONS.md](OPERATIONS.md) |
| NFR-06 | Code in Git with reviews | Git repository, tests in GitHub Actions | `.github/workflows/tests.yml` |
| NFR-07, K10 | Within budget | Free trial capacity; F2 at about 0.38 USD per hour if paid | [ARCHITECTURE.md](ARCHITECTURE.md#cost) |
| NFR-08 | Every run and rule result logged | `pipeline_runs` (also failed runs), `dq_results` | Tested |
| NFR-09 | Editable document sources | Markdown, notebooks, SQL, YAML | This repository |
| K3 | Unique keys, no orphans | Checked on every run before publishing | Tested |
| K4 | Counts and totals reconcile | processed = fact + rejected; total sales; curated = built | Tested |
| K5 | At least 10 rules, no null keys | 38 rules; null keys fail DQ16 | Tested |
| K7 | At least 10 business questions | 14 queries and 4 views | [`fabric/sql/`](../fabric/sql) |
| K8 | Analysts read curated data only | Viewer role or item sharing gives the report and SQL read access, not the notebooks or files | In Fabric, with a second account |
