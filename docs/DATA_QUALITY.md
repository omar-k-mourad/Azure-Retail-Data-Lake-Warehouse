# Data quality

`nb_transform` checks every extract with 38 rules before anything is published. The catalogue with every rule's table, check and severity is [`config/data_quality_rules.yaml`](../config/data_quality_rules.yaml).

## How the rules run

- Rules run in a fixed order: the row rules per table, then the reference rules, then the two fact rules. Each rule sees only the rows that passed the earlier ones, so every rejected row has exactly one reason.
- Duplicates keep the **first** occurrence in the source file; later ones fail the uniqueness rule.
- Every rule's result is appended to `dq_results`; every failing row goes to `dq_quarantine` with the rule that caught it.

## Severities

| Severity | Failing rows | The run |
|---|---|---|
| CRITICAL | Removed, quarantined as `REJECTED` | Stops: nothing is published (`FAILED_QUALITY`); the report keeps the last good day |
| HIGH | Removed, quarantined as `REJECTED` | Publishes the remaining rows; status `SUCCESS_WITH_WARNINGS` |
| WARN | Kept, quarantined as `FLAGGED` | No effect; visible in `dq_results` |

A broken structure (missing or duplicate keys, broken references) would corrupt the star schema, so it blocks. A bad value in one row removes that row. Data that is odd but may be real is only flagged, so real sales are never dropped by a guess.

## Coverage

| Dimension | Rules |
|---|---|
| Completeness | DQ01, DQ02, DQ06, DQ09–DQ11, DQ17, DQ36 |
| Uniqueness | DQ03, DQ07, DQ22–DQ27, DQ30 |
| Validity | DQ04, DQ05, DQ08, DQ12, DQ28, DQ29, DQ31, DQ33–DQ35, DQ37 |
| Consistency | DQ18, DQ32 |
| Referential integrity | DQ13–DQ16, DQ19–DQ21, DQ38 |

All nine source tables are covered.

## Results on the Olist data

Base load (history to 31 Jul 2018): 38 rules, **0 CRITICAL or HIGH failures, 0 rows rejected**; all 105,401 order lines reach the fact table. Four WARN rules flag rows:

| Rule | Flags | Rows |
|---|---|---|
| DQ32 | Carrier hand-off recorded before the purchase | 121 orders |
| DQ37 | Coordinates outside Brazil's bounding box | 42 geolocation rows |
| DQ38 | Category without an English translation | 9 products |
| DQ29 | Payment with fewer than one instalment | 2 payments |

## Checks before publishing

Besides the rules, `nb_transform` checks the star schema it built and publishes only if all pass:

1. Each dimension's surrogate and natural keys are unique.
2. Every fact row finds its row in each dimension (no orphan keys).
3. The fact grain `order_id + order_item_id` is unique.
4. Order lines reconcile: processed = fact + rejected.
5. Total sales reconcile: the sum of `price` in processed = the sum of `sales_amount` in the fact (when nothing was rejected).

After publishing, the curated `fact_sales` must hold exactly the rows and total of this run, and stay partitioned by year and month.

`nb_ingest` adds one more: each processed table, read back, has as many rows as its file.

## Null policy

Missing optional values are not errors: approval, carrier and delivery dates, review comments and product attributes may be empty. The purchase timestamp is required. When both dates exist, delivery must not precede purchase (HIGH) and carrier hand-off should not (WARN).

## Why payments are only compared, not joined

Per order, item price + freight differs from the sum of payments for 378 orders (vouchers, instalment interest); in total payments exceed items by 165,318.88 BRL on the full dataset. This is expected for a marketplace and is why payments stay out of Fact Sales.
