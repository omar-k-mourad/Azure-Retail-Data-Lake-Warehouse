# Data Quality Engineering Review — Updated Build

## Changes in this revision

- Added run-aware rule summaries and severity counts.
- Added true surrogate-key membership checks against each dimension's key set; non-null alone is no longer treated as referential integrity.
- Added source foreign-key checks for order items, payments, and reviews against orders.
- Added natural-key uniqueness checks for products, customers, sellers, and category translation lookup.
- Added required purchase timestamp and delivery chronology checks while preserving optional lifecycle nulls.
- Added fact-grain uniqueness validation (`order_id + order_item_id`).
- Local pandas pipeline uses a critical-quality publication gate; high-severity rejects are quarantined and excluded from downstream entity frames. The Synapse notebook uses a stricter fail-closed gate: any failed rule blocks publication until the team formally approves severity thresholds.
- Added row-conservation reconciliation and order-level financial comparison diagnostics.
- Made report locations explicit in the run manifest and retained root-level compatibility copies of quality/reconciliation outputs.
- Added negative tests for rule failures and critical publication blocking.

## Validation on supplied Olist archive

- Run ID: `20261126T103912Z_9961d03a`
- Status: `SUCCESS`
- Source entities: 9
- Rules evaluated: 26
- Failed rules: 0
- Fact Sales rows: 112,650
- Quarantined records: 0
- Source order-item rows accounted for: 112,650 / 112,650
- Row conservation: `true`

### Financial comparison (diagnostic only)

- Orders with both item and payment measures: 98,665
- Orders with mismatch greater than 0.01: 378
- Item amount (`price + freight_value`): 15,843,553.24
- Payment amount: 16,008,872.12
- Aggregate delta (payments minus item amount): 165,318.88

These figures are not classified as failures in this revision. The business meaning of the difference must be reviewed before establishing a financial reconciliation tolerance or rejection policy.

## Test result

`PYTHONPATH=src python -m pytest -q` → **12 passed**.

## Remaining project-level work

- Run the same quality contract in the target Azure/Synapse environment.
- Verify Azure access controls and analyst access to curated data only.
- Add operational alerting and prove three consecutive successful orchestrated runs.
- Confirm financial reconciliation definitions with the project team / brief before converting diagnostics into pass/fail controls.
