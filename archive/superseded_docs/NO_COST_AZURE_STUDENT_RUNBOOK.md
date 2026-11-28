# No-additional-cost execution path (Azure for Students)

## Scope and honest service boundary

This path uses the existing ADLS Gen2 account `depiretaildata2026` and the already uploaded `raw` container. It does **not** create Synapse, Azure SQL, a Spark pool, a Dedicated SQL pool, or any other billable compute resource. Data transformation runs locally with the project's Python/pandas pipeline; the outputs are uploaded to ADLS Gen2. This is a cost-conscious implementation path, not a claim that Synapse Spark, Synapse Serverless SQL, or Synapse Pipelines ran in Azure.

The Synapse notebooks, pipeline JSON, SQL scripts, and Bicep template remain in the repository as target-platform/reference deliverables. Do not run `azure/deploy.ps1` or deploy `azure/main.bicep` on the no-cost path: that template provisions cloud resources and is not required for this workflow.

## Existing Azure resources

- Subscription: Azure for Students
- Resource group: `rg-depi-retail-dev`
- Storage account: `depiretaildata2026` (ADLS Gen2)
- Raw container: `raw` (nine CSVs verified against local files with SHA256)

The failed Synapse deployment attempts did not create a Synapse workspace. Do not retry random regions. The subscription returned a region eligibility restriction for Synapse in Spain Central and a SQL provisioning restriction in UAE North.

## Output container layout

The sync script creates the following containers if they do not already exist:

- `processed/<entity>/...` — standardized Parquet outputs
- `curated/<dimension-or-fact>/...` — star-schema Parquet outputs
- `audit/quarantine/...`, `audit/reports/...`, `audit/runs/...` — quality, reconciliation and run evidence

The script never writes to or deletes anything in `raw`. It overwrites matching output blob names in the derived containers so repeated runs are idempotent at the path level. Each local run has a unique run ID in its manifest.

## Prerequisites

1. Windows PowerShell.
2. Python 3.11.
3. Azure CLI installed and logged in (`az login`).
4. The signed-in user has **Storage Blob Data Contributor** on `depiretaildata2026` (or a narrower scope covering the three output containers).
5. The original archive is present at `data/source/archive.zip`.

No account keys, passwords, or secrets are needed. Use Entra ID authentication through `--auth-mode login`.

## Run locally

From the project root:

```powershell
.\run_no_cost.ps1
```

This creates `.venv` if needed, installs the local package and test dependencies, runs the pipeline to `data/lake` in Parquet format, and runs pytest. If tests fail, upload is not suggested by the script.

## Upload processed/curated/evidence to ADLS

After the local run and tests succeed:

```powershell
az account show -o table
.\azure\sync_lake_to_adls.ps1 -StorageAccount "depiretaildata2026" -OutputPath ".\data\lake"
```

Verify container contents:

```powershell
az storage blob list --account-name depiretaildata2026 --container-name processed --auth-mode login --query "[].{Name:name,Size:properties.contentLength}" -o table
az storage blob list --account-name depiretaildata2026 --container-name curated --auth-mode login --query "[].{Name:name,Size:properties.contentLength}" -o table
az storage blob list --account-name depiretaildata2026 --container-name audit --auth-mode login --query "[].{Name:name,Size:properties.contentLength}" -o table
```

## Validation and evidence

- Local tests are software validation, not cloud execution evidence.
- The local run manifest and reports are uploaded to `audit`.
- To satisfy the original cloud-specific acceptance criteria, a Synapse-enabled subscription/workspace (or an instructor-approved equivalent) is still required for actual Synapse Spark, serverless SQL, Synapse pipeline Monitor history, and three consecutive cloud pipeline runs.
- Do not label local runs as Azure/Synapse runs in the report or presentation.

## Cost and cleanup

This workflow intentionally avoids provisioning compute. ADLS storage and transactions may still consume the student's existing storage allowance/credits and are not guaranteed to be free. Check Cost Management and delete only derived containers if the team no longer needs them. Preserve `raw` unless the team explicitly decides to remove its source data.
