# reports: evidence

Output of the scripts in `scripts/`, kept as evidence for the Phase 1 acceptance criteria. Files are timestamped (UTC) and never overwritten, except the `latest_*` summaries and history CSVs, which are appended to.

| Folder | Produced by | What it shows | Key file |
|---|---|---|---|
| `azure_validation/` | `validate_azure_curated.py` | Curated star schema read back from ADLS: 18/18 grain, key and orphan checks | `azure_curated_validation_<ts>.json` |
| `orchestration/` | `orchestrate.py` | Per-cycle logs, 3 consecutive successful cloud cycles, failure alerts | `orchestration_history.csv`, `three_run_evidence_console.txt`, `alerts/` |
| `adf/` | `run_adf_pipeline.py` | Data Factory runs: 3/3 successes and the handled-failure demo | `adf_run_history.csv` |
| `warehouse/` | `load_warehouse.py` | Warehouse load: 11/11 checks, row counts and total sales | `warehouse_load_<ts>.json` |
| `analytics/` | `run_analytics.py` | 14 query results (CSV per query) and timings per engine | `<source>_<ts>/summary.json`, `latest_timings_<source>.csv` |
| `security/` | `security_test.py` | 13 access tests (admin mode) | `security_test_admin_<ts>.json` |
| `source_inventory.json` | pipeline profiling | Row and column counts of the 9 source files | |

The pipeline's own evidence (quality results, quarantine, reconciliation, run and drift history) lives with the lake in `data/lake/reports/` and is synced to the `audit` container.

`azure_validation/downloaded/` is a temporary download folder and is not committed.

Evidence from the earliest local-only stage (26 Nov, 26 rules) is in [`archive/early_evidence/`](../archive/early_evidence).
