# Changelog

Newest first. Requirement IDs refer to the DEPI Phase 1 Documentation v1.1. Entries before 2 Dec describe versions that are now in [`archive/`](archive).

## 2 Dec 2026: the Fabric platform, all processing on Spark

- Processing is now Spark only, in two notebooks: `nb_ingest` (raw → processed Delta: trim, nulls, types, file order) and `nb_transform` (38 rules with quarantine, star schema with stable keys, checks before publishing, `MERGE` into the curated tables, Fact Sales partitioned by year and month and Z-ordered by `product_key`). Audit tables `pipeline_runs`, `dq_results`, `dq_quarantine` (FR-05, FR-11, FR-13, FR-17, FR-18).
- `nb_shop_export` (Python) is the simulated shop; `faulty` delivers a broken day and `redeliver` sends it again, for the handled-failure demo.
- Removed `nb_pipeline` (pandas in Fabric) and `nb_spark` (parallel Spark with a parity check): one implementation per job. The pandas package remains as the shop simulator and as the reference in `tests/test_fabric_notebooks.py`, which runs the notebooks on local Spark 3.5 + Delta 3.2: the star schema equals the reference row for row on the base load and an incremental day, the MERGE counts equal the reference change summary (1 Aug: 347 inserted, 691 updated), a rerun changes nothing, a faulty delivery publishes nothing. 3/3 pass.
- New `fabric/sql/analytics_queries.sql` (the 14 business questions on the SQL endpoint, FR-15) and `fabric/sql/explore_raw.sql` (Spark SQL over raw files, FR-04).
- Repository reorganised around the Fabric platform: the Azure version (Data Factory, Container Apps, Azure SQL, Databricks, scripts, evidence, its documents) moved to `archive/azure_version/`. New documentation: `README.md`, `docs/ARCHITECTURE.md`, `DATA_MODEL.md`, `DATA_QUALITY.md`, `OPERATIONS.md`, `TESTING.md`, `REQUIREMENTS_TRACEABILITY.md`, and the setup guide `fabric/README.md`.

## 1 Dec 2026 (branch `fabric-platform`): Microsoft Fabric version

- New `fabric/`: the platform on Fabric in one workspace. Lakehouse `lh_retail` (`Files/source`, `raw/extracts`, `processed`, `curated`, `audit`; Delta tables for the star schema), notebooks `nb_replay` and `nb_pipeline` that run the unchanged Python package from one uploaded wheel, pipeline `pl_daily`, `rpt` views on the SQL analytics endpoint (`fabric/sql/rpt_views.sql`), a Power BI report. Set up through the website; guide in `fabric/README.md`.
- `Lake.local(root, audit_dir=...)` keeps audit evidence in its own folder (the lakehouse layout). Tests: 29/29.
- Checked locally by executing both notebooks against a folder that stands in for the lakehouse: base extract → 105,401 fact rows published; 1 Aug → +347 inserted; unchanged rerun skipped; reset back to 31 Jul.
- Running in Fabric (trial capacity): `pl_daily` delivers a day and publishes the Delta tables; the `rpt` views return 107,878 sale lines and 13,034,605.70 total sales at 7 Aug 2018, identical to the as-of cut computed from the original files. Power BI report `Retail Sales` on the Direct Lake model `sm_retail`.
- `nb_replay` is a Python notebook (no Spark): with both notebooks on Spark the second step failed with `TooManyRequestsForCapacity` (HTTP 430). The guide covers choosing your own trial capacity, attaching the lakehouse to each notebook, and loading the source files from Azure when the upload times out.
- New `fabric/notebooks/nb_spark.ipynb`: the Databricks notebooks NB_01–NB_03 ported to Fabric as one Spark notebook (FR-05, FR-17, FR-18). PySpark cleaning to Delta, the 38 rules with quarantine and stable keys, a Delta star schema in `Files/spark/curated` with Fact Sales partitioned by year and month and Z-ordered by `product_key`, then 20 checks including row-for-row parity with the pandas tables. Third step of `pl_daily` (retry 2 × 120 s for the capacity limit). Tested locally on Spark 3.5.3 + Delta 3.2.1 (Fabric Runtime 1.3 versions): base, 1 Aug, an unchanged rerun and a first run on 2 Aug (keys seeded from the pandas tables) all 20/20, Spark == pandas for all 5 tables; the failure demo fails as intended.
- Cost: the Azure version cost 3.06 USD from 1 Nov to 1 Dec (Cost Management); about 11.50 USD a month for one daily run at list prices, against 0.38 USD an hour for a Fabric F2 capacity while switched on (277 USD a month always on).

## 1 Dec 2026: simulated live feed and event-driven runs

- Olist is historical, so a replay now plays the shop. The full dataset moved into a new `source` container (the shop's system). `retail-dwh replay` (`src/retail_dwh/replay.py`), run as the Container Apps job `caj-depi-retail-replay`, writes one **full daily extract** per call to `raw/extracts/<YYYY-MM-DD>/`, then `_ready.json`. The base extract holds the history to 31 Jul 2018; August 2018 is released one day at a time. Each extract shows the data as it stood at the end of its day: no deliveries, reviews or answers from the future, and the order status rolled back to match.
- The pipeline job reads, for each file, the newest complete extract (`sources.LakeRawSource`); with no extracts it reads the original files as before. An extract dated after the last activity reproduces the full archive exactly (all 5 curated tables identical).
- Data Factory: new storage event trigger `TR_Raw_Extract_Ready` runs `PL_Retail_EndToEnd` when `_ready.json` lands; the daily trigger stays as a safety net. The pipeline's concurrency is now 1, so runs queue instead of overlapping. Resource provider `Microsoft.EventGrid` registered.
- `azure/replay_next_day.ps1` releases the next day (or `-Reset` to 31 Jul 2018) and follows the triggered pipeline run; `azure/deploy_pipeline_job.ps1` creates the replay job, the `source` container, its roles (read `source`, write `raw`) and the event trigger.
- Tests: 28/28 (new `tests/test_replay.py`: the as-of cut, newest-extract reading, half-written extracts ignored, reset, end of data).

## 30 Nov 2026: processing moved to Azure, daily schedule, central logs

- The pipeline now runs in Azure as a Container Apps job (`caj-depi-retail-pipeline`, image `retail-pipeline` in `acrdepiretail2026`). It reads the 9 CSVs in the `raw` container in place (read-only role) and writes `processed`, `curated` and `audit` directly; no PC, no download, no sync. Output is identical to the local pipeline (same curated content hash, 0 rows changed).
- New storage layer `src/retail_dwh/lake.py` (fsspec: local folder or ADLS) and sources `src/retail_dwh/sources.py` (local archive or raw zone); new command `retail-dwh run-lake`; `run_pipeline()` and the local layout are unchanged. `fsspec` is a core dependency; `adlfs` and `azure-identity` are the `azure` extra.
- Data Factory `PL_Retail_EndToEnd` now orchestrates the whole flow: start the job, wait, fail on a bad job status, then load the warehouse only when curated changed (`force_warehouse_load` overrides). `dw.LoadAudit.source` records which curated run was loaded. New dataset `DS_AuditJson`; new trigger `TR_Daily_0200_UTC` (started).
- Monitoring: Log Analytics workspace `log-depi-retail` receives the job's console output and Data Factory pipeline, activity and trigger runs.
- `azure/deploy_pipeline_job.ps1` deploys all of it (registry, image, environment, job, roles, Data Factory, diagnostics) and can be re-run. ACR Tasks are refused on this subscription, so the image is built with Docker in WSL (`Dockerfile`).
- Tests: 24/24 (the atomic-publish test now injects the failure through the storage layer).

## 28 Nov 2026: repository clean-up and documentation

- Moved the Synapse design (notebooks, pipeline, Bicep, SQL 01–08, old diagram) to `archive/synapse_design/`, and superseded documents and early evidence to `archive/`.
- Removed a broken virtual environment copied from another PC, Python caches, the empty `notebooks/` folder and `run_no_cost.ps1` (identical to `run_local.ps1`).
- Rewrote `README.md`, `docs/ARCHITECTURE.md`, `docs/OPERATIONS_RUNBOOK.md`, `docs/REQUIREMENTS_TRACEABILITY.md`, `docs/INTERFACE_CONTRACT.md`, `docs/TEST_PLAN.md`, `docs/QUALITY_STRATEGY.md`, `docs/DATA_DICTIONARY.md`, `docs/MONITORING_AND_SECURITY.md`; replaced `ANALYTICS_NO_COST.md` with `docs/ANALYTICS.md`.
- Added a README to every top-level folder, a documentation index (`docs/README.md`) and a new `docs/architecture.drawio` of the deployed architecture (FR-16).
- `azure/upload_raw.ps1` now matches the real raw layout (container `raw`, original file names at the root); `azure/setup_budget.ps1` defaults to the 50 USD budget in use.
- `.gitignore` covers build output, egg-info and Office lock files.

## 28 Nov 2026: Data Factory, warehouse and Spark

- Data Factory `PL_Retail_EndToEnd`: 3/3 consecutive successful runs and a handled-failure demo (FR-12, FR-13, K1).
- Warehouse staging stores Dim Date's `full_date` as nanoseconds; `dw.usp_swap_from_staging` converts it and checks it against `date_key`.
- SQL server firewall allows Azure services, so Data Factory can connect (team decision).
- Spark lake access: bootstrap through the Data Factory identity attempted and reverted; `PL_Bootstrap_UnityCatalog` now also isolates the credential to the workspace.
- NB_02 no longer caches DataFrames (serverless); `scripts/run_databricks_job.py` defaults to serverless.
- Azure SQL warehouse (`sql/10`), loader (`scripts/load_warehouse.py`, 11/11 checks) and T-SQL query suite (`sql/11`) (FR-09, FR-10).
- Databricks notebooks NB_01–NB_03 rewritten for Delta, partitioning, Z-ordering and a parity check (FR-05, FR-17, FR-18).
- Data Factory, Databricks workspace and access connector created with least-privilege container roles.
- Budget alarms: 50 USD on the resource group and the subscription.
- Security test probes use dedicated probe blobs; new `--analyst` mode.
- Azure CLI calls from Python bypass `cmd.exe` (Windows argument corruption).

## 27 Nov 2026: operations, quality and analytics

- Idempotent runs (`SKIPPED_NO_CHANGE`), `--force` and `--full-refresh`; stable surrogate keys; atomic curated publish with last-known-good fallback (NFR-04).
- 12 new quality rules (26 → 38) and the WARN severity; cross-layer reconciliation; run and rule history with drift alerts (FR-11, NFR-08).
- CLI exit codes 0/1/2.
- Orchestrator `scripts/orchestrate.py` with alerts; 3/3 consecutive cloud cycles.
- 14 analytical queries over ADLS with DuckDB (FR-15, NFR-01); security suite with 13 tests (FR-14).
- Sync: publication gate, MD5-incremental uploads, retries.
- Analyst access script rewritten; tests 12 → 24.

## 26 Nov 2026: baseline

- Local reference pipeline: raw extraction, profiling, cleaning, 26 rules with quarantine, star schema, reconciliation, 12 tests.
- Raw files uploaded to ADLS and SHA256-verified; processed and curated synced; curated validated from Azure (18/18).
- Synapse workspace creation refused by the subscription in both regions that offer it.
