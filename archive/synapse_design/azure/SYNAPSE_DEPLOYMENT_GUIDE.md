# Azure deployment guide (student subscription)

> **Important for the current Azure for Students subscription:** the no-additional-compute-cost path is documented in [`../docs/NO_COST_AZURE_STUDENT_RUNBOOK.md`](../docs/NO_COST_AZURE_STUDENT_RUNBOOK.md). It reuses the existing ADLS account and runs compute locally. Do **not** run the deployment commands below for that path: the Bicep template creates resources and Synapse workspace creation was rejected by the current subscription in the tested regions. The Synapse material below is retained as a target-environment guide, not a successful deployment claim.


This repository now contains deployable infrastructure templates, Synapse notebook source, pipeline JSON, SQL, upload/RBAC scripts, and runbooks. **No resources are deployed until you run the deployment commands in your own subscription.** Review region, quotas, names, costs, and permissions first.

## Architecture delivered

- ADLS Gen2 (StorageV2 + hierarchical namespace), one `retail` filesystem.
- Zones: `raw/olist/<entity>/`, `processed/<entity>/`, `curated/<dimension-or-fact>/`, `quarantine/`, `audit/`.
- Synapse workspace with managed identity, Spark 3.5 pool (small configurable node size, auto-pause), serverless SQL.
- Optional Dedicated SQL Pool (DW100c default in template; provisioned compute costs money while running). It is parameter-controlled and can be omitted.
- Synapse notebooks: raw-to-processed, build-curated, quality/reconciliation.
- Synapse pipeline: `PL_Retail_EndToEnd` with ordered notebook activities.
- Serverless SQL scripts for raw profiling and curated views; dedicated pool DDL/load scripts.

## Runtime choice

The Bicep template pins Synapse Spark 3.5. Spark 3.4 reached end of support on 31 March 2026, so it is intentionally not used. Confirm that Spark 3.5 is available in the selected region/subscription before deployment.

## Prerequisites

1. Azure for Students subscription active, resource provider `Microsoft.Synapse` registered.
2. Azure CLI, Bicep CLI, PowerShell 7 (or Windows PowerShell 5.1 where supported).
3. `Owner` or `Contributor` at resource group for deployment. `User Access Administrator` or `Owner` is needed to create role assignments. For ACL changes, caller needs suitable Storage Blob Data Owner/Owner permissions.
4. Synapse workspace managed identity must be allowed to read/write the lake. Analyst Entra group object ID is required for folder ACLs and SQL user creation.

## Deployment sequence

### A. Login and resource group

```powershell
az login
az account list -o table
az account set --subscription "<SUBSCRIPTION_ID>"
az group create --name "rg-depi-retail-dev" --location "<REGION>"
```

### B. Deploy infrastructure

Use a globally unique lowercase storage account name (3-24 chars), unique Synapse workspace name, and a strong SQL admin password. Do not put passwords in source control or command history; use a secure prompt/parameter file excluded from Git.

```powershell
cd azure
az deployment group create `
  --resource-group "rg-depi-retail-dev" `
  --template-file main.bicep `
  --parameters storageAccountName="<UNIQUE_STORAGE>" workspaceName="<UNIQUE_SYNAPSE>" location="<REGION>" sqlAdminLogin="<SQL_ADMIN>" sqlAdminPassword="<SECURE_PASSWORD>" deployDedicatedSqlPool=false
```

The default is to deploy the storage account, filesystem, Synapse workspace and Spark pool. Keep `deployDedicatedSqlPool=false` initially to control cost. If the project instructor explicitly requires a dedicated pool and the subscription allows it, deploy it separately with `true` and pause it immediately after validation.

### C. Upload immutable raw CSVs

From project root, after deployment:

```powershell
.\azure\upload_raw.ps1 -StorageAccount "<UNIQUE_STORAGE>" -Container "retail" -ArchivePath ".\data\source\archive.zip"
```

The script extracts the archive locally and uploads the nine original CSVs into `raw/olist/<entity>/`. It never writes into `raw` from processing notebooks.

### D. Configure Synapse artifacts

1. Open Synapse Studio for the workspace.
2. Verify the workspace managed identity can read/write the ADLS filesystem. The Spark notebooks use `abfss://` paths with the workspace identity; `LS_ADLS_Retail` is an optional reusable endpoint template, not required by the three notebook activities.
3. Import the three notebooks from `synapse/notebooks/*.ipynb` (or paste source from `synapse/notebooks/source/*.py`) and publish them with the exact names:
   - `NB_01_RawToProcessed`
   - `NB_02_BuildCurated`
   - `NB_03_QualityAndReconciliation`
4. Import `synapse/pipelines/PL_Retail_EndToEnd.json`, bind notebook references, set parameters `storageAccount`, `container`, `runId`, and `loadDedicatedSqlPool`, then Publish All. The pipeline has an optional conditional Script activity for Dedicated SQL Pool loading; it is skipped when `loadDedicatedSqlPool=false`.
5. The notebook source uses `abfss://<container>@<storageAccount>.dfs.core.windows.net/` paths and writes Parquet. Verify the linked service/managed identity has Storage Blob Data Contributor on the filesystem.

### E. Run and monitor

- Trigger `PL_Retail_EndToEnd` with a unique `runId` (for example `manual_20261201_001`).
- Check Monitor > Pipeline runs and activity output. Save screenshots for one successful run and one deliberately handled failure.
- Run three complete end-to-end executions on separate run IDs; confirm no duplicate rows and stable reconciliation. The acceptance criterion is **three consecutive successful Azure runs**, not local runs.

### F. Serverless SQL

Open `sql/04_serverless_curated_views.sql`, replace the storage-account, container, and master-key placeholders, and run it in Synapse serverless SQL to create the database-scoped managed-identity credential and external data source. Then execute `sql/01_serverless_profiling.sql` to profile all nine raw CSVs.

### G. Dedicated SQL Pool (only if enabled)

1. Start the pool.
2. Run `sql/02_warehouse_ddl.sql` in the dedicated pool.
3. Run `sql/08_workspace_identity_permissions.sql` after replacing the workspace name; also grant the workspace identity Storage Blob Data Reader on curated files.
4. Configure `LS_RetailDedicatedPool` using `synapse/linkedServices/LS_RetailDedicatedPool.json` and managed identity.
5. Set pipeline parameter `loadDedicatedSqlPool=true`; the final conditional Script activity truncates and reloads the five warehouse tables using COPY INTO. For manual recovery, use `sql/05_dedicated_load.sql` after replacing paths.
6. Run `sql/03_analytical_queries.sql` and record timings. Acceptance: at least 10 queries, 90% under 10 seconds on the final configured environment.
7. Pause the pool when finished.

## RBAC / ACL design

- Workspace managed identity: Storage Blob Data Contributor at the `retail` filesystem/container scope (required for pipeline writes).
- Analyst group: filesystem root `--x` (traverse only); `curated` directory `r-x` recursively; no ACL on `raw`, `processed`, `quarantine`, or `audit`; no write permission.
- SQL: analysts receive SELECT only on curated views (serverless) or curated schema/tables (dedicated pool); no raw object permissions and no write permissions.
- Use `azure/configure_analyst_acl.ps1` with the Entra group object ID. ACLs must be tested with a real analyst identity; do not infer success from script completion alone.

## Cost controls

- Spark pool is configured with auto-pause. Select the smallest supported node size and minimum node count.
- Dedicated SQL pool is optional and incurs compute charges while online. Do not deploy unless required; pause immediately after use.
- Set a subscription budget and alerts at 50% and 80% in Cost Management (manual portal step; budget scopes/notification recipients vary).
- Delete the resource group after grading if the team no longer needs it.

## Deployment acceptance checklist

See `docs/AZURE_DEPLOYMENT_ACCEPTANCE.md`. The repository includes templates, not proof of live deployment. Add Azure run IDs, query timings, access-test outcomes and screenshots only after executing in your subscription.
