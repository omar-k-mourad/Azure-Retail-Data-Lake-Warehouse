# Testing

Three levels, from fast to realistic.

## 1. Unit tests: the reference package (`pytest -q`, seconds)

`src/retail_dwh` is a tested pandas implementation of the same rules and model. It plays two parts: it generates the shop's daily extracts (`replay.py`), and it is the **reference** the Spark notebooks are compared with.

| File | Covers |
|---|---|
| `tests/test_quality.py` | Rule behaviour: null and blank values, keep-first duplicates, ranges, references that must exist, optional dates, critical failures reaching the gate |
| `tests/test_transform.py` | Fact grain, no payment join, unique dimension keys, every fact date in Dim Date |
| `tests/test_pipeline.py` | The publication gate: blocked on a CRITICAL failure, published otherwise |
| `tests/test_operations.py` | Reruns, stable keys on incremental loads, full refresh, HIGH rows quarantined, WARN rows kept, last good version kept on failure |
| `tests/test_replay.py` | The shop export: the as-of cut (no future events, statuses rolled back), base and daily extracts, incomplete extracts ignored, reset |

These run in GitHub Actions on every push (`.github/workflows/tests.yml`).

## 2. The Fabric notebooks on local Spark (`tests/test_fabric_notebooks.py`, minutes)

Runs the three notebooks unchanged on Spark 3.5 with Delta 3.2 (the Fabric Runtime 1.3 versions), against a folder laid out like the lakehouse and the real Olist data:

| Test | Asserts |
|---|---|
| Base load, then 1 Aug | The five curated tables equal the reference package's star schema row for row, on the base load and after the incremental day; the MERGE's inserted and updated counts equal the reference's change summary; Fact Sales is partitioned by year and month and Z-ordered |
| Rerun | Processing the same extract again inserts and updates nothing |
| Faulty delivery | A day with one order listed twice fails with `FAILED_QUALITY`, publishes nothing and is logged; the redelivered day goes through |

Needs Java 17, `pip install -e ".[dev,spark]"` and `data/source/archive.zip`; skipped otherwise (as in CI). On Windows, run it in WSL.

## 3. In Fabric

Every run checks itself: the rules and the checks before and after publishing ([DATA_QUALITY.md](DATA_QUALITY.md)), and the result is in `pipeline_runs`. The acceptance runs on the platform are recorded in [REQUIREMENTS_TRACEABILITY.md](REQUIREMENTS_TRACEABILITY.md).
