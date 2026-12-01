# Test plan and results

## Automated tests (pytest, 24/24 pass)

Run with `.\.venv\Scripts\python.exe -m pytest -q`. Tests build small synthetic datasets in temporary folders and never touch the real lake. CI: `.github/workflows/tests.yml` runs the suite on every push.

| ID | Area | Test | Automated by |
|---|---|---|---|
| T01 | DQ | Null and blank keys are rejected | `test_quality.py::test_not_null_rule_rejects_null_and_blank` |
| T02 | DQ | Duplicates: keep first, quarantine the rest | `test_quality.py::test_unique_rule_keep_first_policy` |
| T03 | DQ | Negative and non-numeric values rejected | `test_numeric_nonnegative`, `test_range` |
| T04 | DQ | Foreign keys checked by membership, not only non-null | `test_foreign_key_exists_checks_membership_not_only_not_null` |
| T05 | DQ | Required versus optional dates; date order | `test_date_validity_*`, `test_date_not_before_*` |
| T06 | DQ | A CRITICAL failure reaches the publish gate | `test_critical_failure_is_exposed_to_gate` |
| T07 | Model | Fact grain kept; payments not joined | `test_transform.py::test_fact_grain_and_no_payment_join` |
| T08 | Model | Dimension keys unique; every fact date resolves | `test_dimension_keys_are_unique_and_fact_date_key_resolves` |
| T09 | Gate | Curated blocked on CRITICAL failure; published otherwise | `test_pipeline.py` (2 tests) |
| T10 | Idempotency | Unchanged source skipped; forced rerun identical | `test_operations.py` (2 tests) |
| T11 | Incremental | Existing keys kept, new keys added; full refresh reassigns | `test_operations.py` (2 tests) |
| T12 | Failure | Failed rerun keeps last good; missing file/archive recorded; atomic publish | `test_operations.py` (4 tests) |
| T13 | Quarantine | HIGH rows never reach curated; WARN rows kept; unknown severity rejected | `test_operations.py` (3 tests) |
| T14 | Monitoring | Drift alerts on row drop and newly failing rule | `test_drift_monitor_alerts_on_row_count_drop_and_new_rule_failure` |

## Integration and acceptance tests (Azure)

| ID | Test | Expected | Result | Evidence |
|---|---|---|---|---|
| A01 | Raw files equal the source archive | Identical SHA256 | Pass | upload log (26 Nov) |
| A02 | Curated in ADLS: grain, keys, orphans | 18/18 | Pass (4 runs) | `reports/azure_validation/` |
| A03 | 3 consecutive end-to-end cycles | 3/3, identical content | Pass | `reports/orchestration/` |
| A04 | Warehouse load reconciles | 11/11 | Pass | `reports/warehouse/` |
| A05 | 3 consecutive Data Factory runs | 3/3 Succeeded | Pass | `reports/adf/adf_run_history.csv` |
| A06 | Handled failure in Data Factory | Alert written, run Failed, warehouse unchanged | Pass | Monitor, `audit/alerts/` |
| A07 | Handled failure in the orchestrator | Alert + non-zero exit | Pass | `reports/orchestration/alerts/` |
| A08 | ≥ 10 queries, 90 % under 10 s | 14/14 | Pass | `reports/analytics/` |
| A09 | Same answers on DuckDB and T-SQL | Identical | Pass | `reports/analytics/*/Q*.csv` |
| A10 | Anonymous access denied | 401 | Pass | `reports/security/` |
| A11 | Read-only analyst reads curated only | 200 on curated; 403 on write, delete, raw, processed, audit | Pass | `reports/security/` |
| A12 | Analyst test with a second account | Same as A11 | Pending | `scripts/security_test.py --analyst` |
| A13 | Spark output equals the reference | NB_03 parity = 0 differences | Pending | Blocked on lake access |
