# Local Validation Evidence

- Validated run: `20261126T103912Z_9961d03a`
- Result: SUCCESS
- Data Quality rules: 26 evaluated, 0 failed
- Fact Sales: 112,650 rows
- Quarantine: 0 rejected rows
- Row conservation: true (112,650 source order-item rows accounted for)
- Automated tests: 12 passed
- Financial reconciliation: diagnostic only; 378 orders differ by more than 0.01 between item-derived total and payment total. See `docs/DATA_QUALITY_REVIEW.md` and `reports/validation/reconciliation.json`.

This is local validation evidence. It is not evidence of Azure deployment, live Synapse pipeline runs, analyst access-control tests, or three successful Azure orchestration runs.
