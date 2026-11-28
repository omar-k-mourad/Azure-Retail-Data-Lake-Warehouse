# Azure deployment acceptance checklist

This checklist maps to the DEPI Phase 1 v1.1 acceptance criteria. Check only after a real Azure test and attach evidence.

| Requirement | Test | Evidence to capture | Status |
|---|---|---|---|
| FR-01 / US-05 | Upload nine original CSVs; compare names, byte sizes and row counts | Storage browser + upload log + raw count report | NOT RUN |
| FR-02 | Inspect raw/processed/curated/quarantine/audit folder layout | ADLS screenshot | NOT RUN |
| FR-03 | Confirm raw objects unchanged after pipeline | file size/MD5 or SHA256 before/after | NOT RUN |
| FR-04 / US-04 | Run serverless OPENROWSET on all raw entities | SQL script and result screenshots | NOT RUN |
| FR-05 / FR-06 | Run Spark notebooks; confirm processed and curated Parquet | notebook run outputs + file listing | NOT RUN |
| FR-07 / FR-08 | Validate star schema, unique surrogate keys, DimDate coverage | DDL + SQL validation output | NOT RUN |
| FR-09 | Create curated serverless views | view definitions + sample query results | NOT RUN |
| FR-10 | Load warehouse and compare counts | source/curated/warehouse reconciliation | NOT RUN |
| FR-11 | Execute >=10 DQ checks and quarantine invalid records | DQ report + quarantine sample | NOT RUN |
| FR-12 / FR-13 | Run pipeline success and handled failure | Synapse Monitor screenshots | NOT RUN |
| FR-14 / US-08 | Analyst can read curated, denied raw and all writes | signed-in analyst test log | NOT RUN |
| FR-15 | Execute >=10 analytical queries | query results and elapsed times | NOT RUN |
| NFR-01 | >=90% queries <10 sec | timing sheet from target warehouse | NOT RUN |
| NFR-04 / K1 | Three consecutive end-to-end Azure successes | three run IDs + Monitor history | NOT RUN |
| NFR-07 | Budget alerts and pause compute when idle | Cost Management + pool state screenshot | NOT RUN |

## Three-run evidence log

| Attempt | Pipeline run ID | Status | Fact rows | DQ critical failures | Reconciliation | Screenshot/reference |
|---|---|---|---:|---:|---|---|
| 1 | | | | | | |
| 2 | | | | | | |
| 3 | | | | | | |

Do not mark Azure requirements complete based on local execution or template validation.
