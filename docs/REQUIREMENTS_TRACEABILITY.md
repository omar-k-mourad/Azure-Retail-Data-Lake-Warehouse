# Requirements traceability (DEPI Phase 1 v1.1)

Status as of 28 Nov 2026. "Met" means executed in Azure or on the real data, with the evidence file listed.

## Functional requirements

| ID | Requirement | Implementation | Status | Evidence |
|---|---|---|---|---|
| FR-01 | Upload raw files to ADLS Gen2 | `azure/upload_raw.ps1` | Met | 9 CSVs in `raw`, SHA256-verified (26 Nov) |
| FR-02 | Raw, processed, curated zones | Containers `raw`, `processed`, `curated` (+ `audit`) | Met | [ARCHITECTURE.md](ARCHITECTURE.md) |
| FR-03 | Raw kept unchanged | No process writes to `raw`; sync never touches it; Spark identity is Reader | Met | `azure/sync_lake_to_adls.ps1`, role assignments |
| FR-04 | SQL exploration over lake files | DuckDB over ADLS (`scripts/run_analytics.py --source azure`) | Partly | Curated queried in place; raw-file exploration script still to add |
| FR-05 | PySpark cleaning | `databricks/notebooks/NB_01–NB_03` | Partly | Written and imported; cannot read the lake yet |
| FR-06 | Parquet in processed and curated | `src/retail_dwh/io.py` | Met | 9 processed + 5 curated Parquet files in ADLS |
| FR-07 | Star schema with surrogate keys | `src/retail_dwh/transform.py`, `sql/10` | Met | `reports/azure_validation/` (18/18) |
| FR-08 | Generated Dim Date | `build_dimensions` | Met | 774 days; every fact date resolves |
| FR-09 | External tables or views | `rpt` views in `sql/10` | Met | `reports/warehouse/` (4 views return rows) |
| FR-10 | Load curated into a warehouse | Data Factory + `dw.usp_swap_from_staging`; `scripts/load_warehouse.py` | Met | `reports/warehouse/` (11/11), `dw.LoadAudit` |
| FR-11 | Data-quality checks, logging, quarantine | `src/retail_dwh/quality.py`, `pipeline.py` | Met | 38 rules; `quality_results.csv`, quarantine, history |
| FR-12 | Orchestrated pipeline | `adf/pipeline/PL_Retail_EndToEnd.json` + triggers `TR_Raw_Extract_Ready` (event: daily extract landed) and `TR_Daily_0200_UTC`; processing as Container Apps job; simulated daily feed `retail-dwh replay` | Met | Whole flow in Azure, started by new data; 3/3 runs on 28 Nov, cloud-job runs on 30 Nov (`reports/adf/`), event-driven runs for the base extract and 1 Aug 2018 on 1 Dec (`audit/adf/runs/`) |
| FR-13 | Monitoring and a visible handled failure | Data Factory Monitor + failure branches (job failure, load failure); Log Analytics `log-depi-retail` | Met | Copy-failure demo and job-failure test (30 Nov), `audit/alerts/` |
| FR-14 | Role-based access | Container-scoped roles; `analyst_reader` SQL role; `azure/configure_analyst_acl.ps1` | Partly | 13/13 tests with a read-only credential; second-account test pending |
| FR-15 | At least 10 analytical queries | `sql/09`, `sql/11` | Met | 14 queries, `reports/analytics/` |
| FR-16 | Architecture diagram, folder docs, README | `README.md`, `docs/`, folder READMEs, `docs/architecture.drawio` | Met | This repository |
| FR-17 (S) | Partitioned fact | NB_02 (year, month) | Partly | Runs once Spark can read the lake |
| FR-18 (C) | Delta Lake and optimisation | NB_02 (Delta, Z-order) | Partly | Same dependency |
| FR-19 (C) | Dashboard | none | Not started | Optional |

## Non-functional requirements and KPIs

| ID | Target | Status | Evidence |
|---|---|---|---|
| NFR-01, K6 | 90 % of queries under 10 s | Met | 14/14 under 0.65 s (warehouse); 14/14 under 10 s (ADLS) |
| NFR-02 | ≥ 100,000 fact rows | Met | 112,650 |
| NFR-03 | RBAC, encryption, no secrets | Met | HTTPS, TLS 1.2, Entra-only SQL, no keys in code |
| NFR-04, K1 | Safe reruns; 3 consecutive runs | Met | Idempotent skip, atomic publish, transactional swap; 3/3 runs |
| NFR-05 | README usable by a teammate | Met (pending walk-through) | `README.md`, [OPERATIONS_RUNBOOK.md](OPERATIONS_RUNBOOK.md) |
| NFR-06 | Code in Git with reviews | Not met | Repository not yet pushed; CI workflow ready |
| NFR-07, K10 | Within budget | Met | Under 3 USD spent; 50 USD alarms |
| NFR-08 | Every run and DQ result logged | Met | Run, rule and drift history in `audit`; `dw.LoadAudit`; Monitor; job and Data Factory logs in Log Analytics |
| NFR-09 | Editable document sources | Met | Markdown, SQL, JSON, draw.io |
| K3 | 0 orphans, unique keys | Met | 18/18; enforced foreign keys in SQL |
| K4 | Counts and totals reconcile | Met | Raw = processed = curated = warehouse; 13,591,643.70 |
| K5 | ≥ 10 rules, 0 % null keys | Met | 38 rules; 0 null keys |
| K7 | ≥ 10 business questions | Met | 14 queries, 4 views |
| K8 | Analyst reads curated only | Partly | Proven with a read-only credential; second account pending |
