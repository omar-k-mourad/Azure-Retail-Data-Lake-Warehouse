# Data quality strategy

## Execution model

- Every run gets a UTC `run_id`.
- 38 rules run in a fixed order (`_row_rules`, then `_reference_rules`, then the fact rules in `src/retail_dwh/pipeline.py`). Each rule sees only rows that passed earlier rules, so every rejected row has exactly one reason.
- Duplicates use a keep-first policy: the first occurrence in source order is kept, later ones are quarantined.
- The readable catalogue is [`config/data_quality_rules.yaml`](../config/data_quality_rules.yaml); the Spark notebook NB_02 implements the same rules in the same order.

## Severities

| Severity | Failing rows | Run |
|---|---|---|
| CRITICAL | Rejected to quarantine | Publishing blocked (`FAILED_QUALITY`); last good curated layer kept |
| HIGH | Rejected to quarantine | Publishes, status `SUCCESS_WITH_WARNINGS` |
| WARN | Flagged in quarantine, kept in the data | No effect on status; monitored for drift |

Structural problems (missing keys, duplicates, broken references) block, because they would corrupt the model. A bad value in one row removes that row. Suspicious but possibly real data is only flagged, so real sales are never deleted.

## Coverage

| Dimension | Rules |
|---|---|
| Completeness | DQ01, DQ02, DQ06, DQ09–DQ11, DQ17, DQ36 |
| Uniqueness | DQ03, DQ07, DQ22–DQ27, DQ30 |
| Validity | DQ04, DQ05, DQ08, DQ12, DQ28, DQ29, DQ31, DQ33–DQ35, DQ37 |
| Consistency | DQ18, DQ32 |
| Referential integrity | DQ13–DQ16, DQ19–DQ21, DQ38 |

Every one of the 9 entities has at least one rule.

## Results on the Olist data (run 20261127T230247Z_7228eb5f)

- 0 CRITICAL or HIGH failures; 0 rows rejected; all 112,650 order items reach Fact Sales.
- 4 WARN rules flag 223 rows: DQ32 carrier date before purchase (166 orders), DQ37 coordinates outside Brazil (42), DQ38 untranslated category (13 products), DQ29 installments below 1 (2 payments).

## Null policy

Optional lifecycle timestamps, review comments and product attributes are not rejected when missing. The purchase timestamp is required. When both are present, the delivery and carrier dates must not precede purchase (HIGH and WARN respectively).

## Reconciliation

1. **Layer reconciliation:** raw = processed, and processed = validated + rejected, for all 9 entities; processed and curated counts are re-read from the written files.
2. **Fact conservation:** source order items = rejected before the fact + rejected by fact rules + fact rows.
3. **Revenue diagnostic (not a rule):** per order, item price + freight versus payments. 378 orders differ by more than 0.01; in total payments exceed items by 165,318.88 BRL (vouchers, installments, interest). This is why payments are not joined into the fact.
4. **Warehouse:** row counts and total sales in Azure SQL equal the curated layer.

## Monitoring

Rule results are appended to `reports/quality_history.csv` on every run. Drift alerts fire when a rule that passed now fails, or its failure rate rises by more than 1 percentage point, compared with the last published run. See [MONITORING_AND_SECURITY.md](MONITORING_AND_SECURITY.md).
