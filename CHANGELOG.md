# Changelog

Newest first. Requirement IDs refer to the DEPI Phase 1 Documentation v1.1. The reasons behind each change are explained in [docs/PROJECT_GUIDE.html](docs/PROJECT_GUIDE.html).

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
