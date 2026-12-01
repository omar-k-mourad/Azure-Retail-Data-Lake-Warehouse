# Documentation

Start with [DELIVERY_STATUS.md](DELIVERY_STATUS.md) for where the project stands, then [ARCHITECTURE.md](ARCHITECTURE.md).

## Design

| Document | Contents |
|---|---|
| [ARCHITECTURE.md](ARCHITECTURE.md) | Data flow, components, Azure resources, lake layout, identities |
| [architecture.drawio](architecture.drawio) | Editable architecture diagram (open in draw.io / diagrams.net) |
| [DATA_DICTIONARY.md](DATA_DICTIONARY.md) | Every curated and warehouse column, grain, keys, modelling rules |
| [STAR_SCHEMA.mmd](STAR_SCHEMA.mmd) | Star schema as a Mermaid ER diagram |
| [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md) | Names, paths, formats, parameters and statuses shared by all components |

## Quality and operations

| Document | Contents |
|---|---|
| [QUALITY_STRATEGY.md](QUALITY_STRATEGY.md) | Severities, the 38 rules by category, results, reconciliation |
| [OPERATIONS_IDEMPOTENCY_INCREMENTAL.md](OPERATIONS_IDEMPOTENCY_INCREMENTAL.md) | Run statuses, safe reruns, stable keys, atomic publish, failure handling |
| [OPERATIONS_RUNBOOK.md](OPERATIONS_RUNBOOK.md) | Setup, routine commands, checking runs, troubleshooting, demo preparation, teardown |
| [MONITORING_AND_SECURITY.md](MONITORING_AND_SECURITY.md) | Orchestration, drift, alerts, security controls, identities, access tests |
| [ANALYTICS.md](ANALYTICS.md) | The 14 queries, business views, performance, findings |
| [TEST_PLAN.md](TEST_PLAN.md) | Automated tests and Azure acceptance tests with results |

## Status and presentation

| Document | Contents |
|---|---|
| [DELIVERY_STATUS.md](DELIVERY_STATUS.md) | Verified results, what is not running and why, remaining work |
| [REQUIREMENTS_TRACEABILITY.md](REQUIREMENTS_TRACEABILITY.md) | Every Phase 1 FR, NFR and KPI with implementation and evidence |
| [PROJECT_GUIDE.html](PROJECT_GUIDE.html) | Every decision and change, with the requirements scorecard (also published as a private page) |
| [DEPI_Repository_Guide_and_Discussion_Prep.docx](DEPI_Repository_Guide_and_Discussion_Prep.docx) | Detailed repository walkthrough with discussion questions and model answers |
| [Six_Roles_Discussion_Guide.pdf](Six_Roles_Discussion_Guide.pdf) | The six-role discussion structure and sample questions |

Older documents from the Synapse and no-cost stages are in [`../archive/`](../archive).
