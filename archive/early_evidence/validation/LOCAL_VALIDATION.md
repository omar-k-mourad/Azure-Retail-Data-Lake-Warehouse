# Local validation evidence

Executed against the supplied Olist archive on 26 Nov 2026 in the build environment.

- `pytest`: 12 passed.
- End-to-end local pipeline: SUCCESS.
- Source entities: 9.
- Data-quality rules: 26; failed rules: 0.
- Fact Sales: 112,650 rows.
- Quarantined records: 0.
- Row conservation: true (112,650 source order-item rows accounted for).
- Curated publication allowed: true.
- Revenue reconciliation is diagnostic: 98,665 orders had both measures; 378 exceeded a 0.01 difference tolerance. This is not a pass/fail gate because order-level payment events may differ from item + freight totals.

This is local evidence only. It does not prove Synapse deployment, live Azure pipeline runs, RBAC/ACL tests, warehouse timings, cost alerts, or the required three consecutive Azure successes.
