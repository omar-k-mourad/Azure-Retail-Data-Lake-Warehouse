# azure: PowerShell for the Azure side

All scripts sign in with Entra ID through the Azure CLI (`az login`); none use account keys. Run them from the repository root.

| Script | Purpose | Typical use |
|---|---|---|
| `upload_raw.ps1` | One-time upload of the 9 original CSVs to the `raw` container. Never overwrites an existing blob | `.\azure\upload_raw.ps1` |
| `sync_lake_to_adls.ps1` | Uploads `processed`, `curated` and audit evidence from `data\lake` to ADLS. Data is uploaded only if the last run published; only files whose MD5 changed are sent; retries on errors; never touches `raw` | `.\azure\sync_lake_to_adls.ps1` (also step 3 of `scripts\orchestrate.py`) |
| `setup_budget.ps1` | Creates or updates a monthly budget with email alerts | `.\azure\setup_budget.ps1 -ContactEmail <email> -Amount 50 -Scope subscription` |
| `configure_analyst_acl.ps1` | Gives an analyst read-only access to `curated` only (container-scoped role, or ACL mode) | `.\azure\configure_analyst_acl.ps1 -AnalystObjectId <id> -PrincipalType User` |

## Deployed resources

Resource group `rg-depi-retail-dev`. Names, regions and roles are listed in [`docs/ARCHITECTURE.md`](../docs/ARCHITECTURE.md). The resources were created with the Azure CLI; the commands and the reasons for each setting (regions, serverless SQL, no NAT gateway, Entra-only SQL) are recorded in the Project Guide ([`docs/PROJECT_GUIDE.html`](../docs/PROJECT_GUIDE.html)).

The infrastructure-as-code written for the original Synapse design (`main.bicep`, `deploy.ps1`) is kept in [`archive/synapse_design/azure/`](../archive/synapse_design/azure). Do not deploy it: the subscription refuses Synapse.

## Permissions needed

| Script | Caller needs |
|---|---|
| `upload_raw.ps1`, `sync_lake_to_adls.ps1` | Storage Blob Data Contributor on the target containers |
| `setup_budget.ps1` | Cost Management Contributor (or Owner) on the scope |
| `configure_analyst_acl.ps1` | Owner or User Access Administrator on the storage account (to assign roles) |
