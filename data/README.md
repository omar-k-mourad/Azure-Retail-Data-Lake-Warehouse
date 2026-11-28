# data

Not committed to Git (see `.gitignore`); this folder exists on each machine that runs the pipeline.

| Path | Content |
|---|---|
| `source/archive.zip` | The Olist Brazilian e-commerce dataset (9 CSV files, about 43 MB zipped). Download it from Kaggle ("Brazilian E-Commerce Public Dataset by Olist") and place it here |
| `lake/` | Local copy of the lake, written by `python -m retail_dwh.cli run` |

## `lake/` layout

```
raw/<entity>/<original file>.csv        extracted source files
processed/<entity>/data.parquet         cleaned and typed entities
curated/<table>/data.parquet            star schema (synced to the curated container)
quarantine/rejected_records.csv         rejected and flagged rows
reports/                                quality results, reconciliation, run and quality history, drift, profiling
runs/<run_id>/                          per-run manifest, quality results and quarantine
state/pipeline_state.json               last published run (archive hash, content hashes)
run_manifest.json                       manifest of the latest run
```

Everything under `lake/` can be regenerated from `source/archive.zip` with `.\run_local.ps1`. The Azure copy is the reference for processed, curated and audit data.
