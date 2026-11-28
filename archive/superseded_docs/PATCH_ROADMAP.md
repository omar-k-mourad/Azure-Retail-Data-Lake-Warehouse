# Patch Roadmap

Patches are additive. Each patch must preserve earlier public contracts unless a versioned migration is supplied.

| Patch | Capability | Status | Acceptance |
|---|---|---|---|
| P01 | Immutable raw ZIP ingestion | Implemented | All CSVs extracted, original source preserved |
| P02 | Profiling and schema inventory | Implemented | Per-entity JSON + summary CSV |
| P03 | DQ engine, rule results, quarantine | Implemented | Rule-level pass/fail metrics and rejected rows |
| P04 | Standardization and Parquet/CSV output | Implemented | Typed dates/numerics, processed outputs |
| P05 | Four dimensions and Fact Sales | Implemented | One row per order item; no payment fanout |
| P06 | SQL warehouse and analytical queries | Templates | Deploy and validate in Synapse |
| P07 | Local orchestration and run manifest | Implemented | Unique run ID, output reports |
| P08 | Tests, monitoring, Azure deployment | Starter | Execute tests and cloud acceptance in target subscription |

## How to add a patch

1. Create `docs/patches/P09_<name>.md`.
2. Add implementation under a new module or a backward-compatible extension.
3. Add configuration under `config/`.
4. Add tests under `tests/`.
5. Update `config/patches.yaml`.
6. Update README and interface contracts.
7. Run the complete test suite.
8. Never mark a patch implemented until it has actually been executed and tested.

## Known next patches

- P09: Incremental watermark-based ingestion and batch ledger.
- P10: SCD Type 2 for selected dimensions if history is required.
- P11: Azure Synapse pipeline JSON/ARM deployment and managed identity wiring.
- P12: Dedicated data-quality dashboard / Power BI.
- P13: Delta Lake only after core pipeline is stable.
