# Idempotency, incremental processing, reconciliation and failure handling (P10)

Applies to the pipeline in `src/retail_dwh/pipeline.py`. Tests: `tests/test_operations.py`. File paths below are relative to the lake folder (`data/lake` locally; the `audit` container in Azure for reports, runs, quarantine and state).

## Run statuses and exit codes

| Status | Meaning | Curated layer | CLI exit |
|---|---|---|---:|
| `SUCCESS` | No CRITICAL/HIGH failure (WARN observations allowed) | Published atomically | 0 |
| `SUCCESS_WITH_WARNINGS` | HIGH rule rows quarantined, or a reconciliation check failed | Published | 0 |
| `SKIPPED_NO_CHANGE` | Source archive SHA256 equals last published run | Untouched | 0 |
| `FAILED_QUALITY` | A CRITICAL rule failed | **Not** published; last-known-good kept | 2 |
| `FAILED_ERROR` | Exception (missing file, I/O error, ...) | Untouched | 1 |

Every status, including failures, writes `runs/<run_id>/run_manifest.json` and appends one row to `reports/run_history.csv`.

## Idempotency

1. **Change detection.** The SHA256 of the source archive is compared with `state/pipeline_state.json` (written only after a successful publish). If they match and the curated layer exists, the run is recorded as `SKIPPED_NO_CHANGE` and nothing is rewritten. Use `--force` to reprocess anyway.
2. **Deterministic outputs.** Reprocessing the same input produces byte-identical Parquet and identical `curated_content_sha256` values in the manifest. This was verified on the full Olist data and by `test_forced_rerun_produces_identical_curated_content`.
3. **Overwrite semantics.** Each table is one file at a fixed path (`<table>/data.parquet`), replaced as a whole. Reruns therefore cannot append duplicates, and fact-grain uniqueness (DQ26) is re-checked on every run.
4. **Incremental cloud sync.** `azure/sync_lake_to_adls.ps1` compares each local file's MD5 with the Content-MD5 that Azure stores on the blob. Unchanged files are skipped, so repeated syncs cost no upload time and almost no storage transactions.
5. **Warehouse loads.** Data Factory truncates each staging table before copying, and `dw.usp_swap_from_staging` replaces the `dw` tables in one transaction. Repeated loads of the same curated data leave the warehouse identical; each load adds one row to `dw.LoadAudit`.

## Incremental processing

Olist is a static snapshot, so the pipeline recomputes from the full source each run. Results stay incremental-safe in two ways:

- **Stable surrogate keys** (`transform.assign_surrogate_keys`). Natural keys already published keep their surrogate key. New members get `max(previous key) + 1`, and retired keys are never reused. Facts from earlier runs therefore never point at a different dimension row after a reload. `--full-refresh` deliberately reassigns keys 1..n.
- **Change summary per table.** The manifest reports `inserted / updated / unchanged / removed` counts by natural key against the previous curated layer, for example:

```json
"dim_product": {"inserted": 1, "updated": 1, "unchanged": 1, "removed": 0}
```

On the real data, the first run with stable keys reproduced the curated layer already validated in Azure exactly (0 inserted, updated or removed in every table).

## Cross-layer reconciliation

`reports/reconciliation.json` (and `reports/layer_reconciliation.csv`) contains these checks:

| Check | Rule |
|---|---|
| Raw → Processed | rows read from the raw CSV = rows **re-read** from the written processed file |
| Processed → Validated | processed = validated + REJECTED (FLAGGED rows stay in the flow) |
| Validated → Curated | each dimension = validated source entity; fact = validated order_items − fact-rule rejects |
| Disk vs memory | curated rows re-read from disk = rows built in memory |
| Fact row conservation | source items = rejected before fact + rejected by fact rules + published fact rows |

Any failed check downgrades the status to `SUCCESS_WITH_WARNINGS` and is visible in `run_history.csv` (`layer_reconciliation_passed`).

## Quarantine

- `quarantine/rejected_records.csv` holds the latest copy, and `runs/<run_id>/rejected_records.csv` keeps an immutable per-run copy.
- Every row carries `dq_run_id, dq_entity, dq_rule_id, dq_rule_name, dq_severity, dq_action`.
- `dq_action = REJECTED` (CRITICAL/HIGH): the row is removed from the flow and never reaches curated (tested).
- `dq_action = FLAGGED` (WARN): the row is kept and listed for investigation (tested).

## Failure handling

| Failure | Behaviour | Test |
|---|---|---|
| CRITICAL DQ failure on rerun | `FAILED_QUALITY`; previous curated kept; state still points at last good run | `test_failed_quality_rerun_keeps_last_known_good_curated` |
| Source file missing from archive | `FAILED_ERROR` manifest + history row; curated untouched | `test_missing_source_file_aborts_and_records_failure` |
| Archive missing | `FAILED_ERROR` recorded | `test_missing_archive_is_recorded_as_failed_error` |
| Write fails mid-publish | staging discarded, no partial star schema | `test_curated_publish_is_atomic_when_a_write_fails` |
| Transient Azure error during sync | each upload retried 3× with backoff | `sync_lake_to_adls.ps1` |
| Cloud publish after a failed run | sync uploads processed/curated **only** if `curated_published = true` | `sync_lake_to_adls.ps1` |
| Any orchestrated step fails | cycle stops, alert raised (see MONITORING_AND_SECURITY.md) | `scripts/orchestrate.py` |
