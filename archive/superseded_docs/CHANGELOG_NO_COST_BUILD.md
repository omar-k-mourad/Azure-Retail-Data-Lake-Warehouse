# No-cost build change log

## Changes in this package

1. Added `run_no_cost.ps1` to create/use a local Python 3.11 virtual environment, install the project and test dependencies, run the end-to-end local pipeline to Parquet, and execute pytest. Upload is not attempted if pipeline or tests fail.
2. Added `azure/sync_lake_to_adls.ps1` to upload local `processed`, `curated`, `quarantine`, `reports`, and `runs` outputs to separate containers in the existing ADLS Gen2 account using Azure CLI Entra ID authentication. It does not write to the existing `raw` container.
3. Added a subscription-specific runbook and no-cost architecture diagram, including exact current resource names, commands, permissions, and evidence limitations.
4. Updated the main README and Azure README to distinguish the executable no-cost route from the retained Synapse target assets. The deployment template is explicitly not part of the no-cost route.
5. Updated `.env.example` to reflect the existing Azure resources and output containers; it contains no credentials.
6. Removed Python and pytest cache artifacts from the distributable package.

## Validation performed for this revision

- `PYTHONPATH=src python -m pytest -q`: **12 passed**.
- Full Olist CSV-mode pipeline run: **SUCCESS**, 9 entities, 26 quality rules, 0 failed rules, 112,650 Fact Sales rows, curated publication allowed.
- Parquet-mode execution was not run in the build environment because `pyarrow` is not installed in that isolated environment. The project declares `pyarrow` as a runtime dependency; the supplied Windows run script installs the project dependencies before executing Parquet mode.
- Azure upload was not executed from this build environment because it has no access to the user's Azure login/session. The user must run the sync script on their Windows machine after logging in with Azure CLI and confirming Storage Blob Data Contributor permissions.
- No Synapse workspace, Spark pool, SQL pool, or cloud pipeline deployment is claimed.
