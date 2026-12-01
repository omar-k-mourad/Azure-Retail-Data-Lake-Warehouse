# azure: PowerShell for the Azure side

All scripts sign in with Entra ID through the Azure CLI (`az login`); none use account keys. Run them from the repository root.

| Script | Purpose | Typical use |
|---|---|---|
| `deploy_pipeline_job.ps1` | Deploys the cloud processing path: container registry, image (built with Docker in WSL), Log Analytics, Container Apps environment, the pipeline and replay jobs, the `source` container, least-privilege roles, Data Factory dataset, pipeline, event and daily triggers, Data Factory diagnostics; optional failure e-mail. Safe to re-run | `.\azure\deploy_pipeline_job.ps1` (add `-AlertEmail <email>` for failure e-mails, `-SkipBuild` to re-apply only) |
| `replay_next_day.ps1` | The simulated shop: starts the replay job, which writes the next day's full extract to `raw/extracts/<day>/`; prints the day's numbers and follows the pipeline run that the extract triggers. The first call releases the base extract (history to 31 Jul 2018) | `.\azure\replay_next_day.ps1` (`-Reset` goes back to 31 Jul 2018, `-NoFollow` returns once the extract has landed) |
| `upload_raw.ps1` | One-time upload of the 9 original CSVs to the `raw` container. Never overwrites an existing blob | `.\azure\upload_raw.ps1` |
| `sync_lake_to_adls.ps1` | Local development only (the cloud job writes ADLS directly). Uploads `processed`, `curated` and audit evidence from `data\lake` to ADLS. Data is uploaded only if the last run published; only files whose MD5 changed are sent; retries on errors; never touches `raw` | `.\azure\sync_lake_to_adls.ps1` (also step 3 of `scripts\orchestrate.py`) |
| `setup_budget.ps1` | Creates or updates a monthly budget with email alerts | `.\azure\setup_budget.ps1 -ContactEmail <email> -Amount 50 -Scope subscription` |
| `configure_analyst_acl.ps1` | Gives an analyst read-only access to `curated` only (container-scoped role, or ACL mode) | `.\azure\configure_analyst_acl.ps1 -AnalystObjectId <id> -PrincipalType User` |

## Deployed resources

Resource group `rg-depi-retail-dev`. Names, regions and roles are listed in [`docs/ARCHITECTURE.md`](../docs/ARCHITECTURE.md). The resources were created with the Azure CLI; the commands and the reasons for each setting (regions, serverless SQL, no NAT gateway, Entra-only SQL) are recorded in the Project Guide ([`docs/PROJECT_GUIDE.html`](../docs/PROJECT_GUIDE.html)).

The infrastructure-as-code written for the original Synapse design (`main.bicep`, `deploy.ps1`) is kept in [`archive/synapse_design/azure/`](../archive/synapse_design/azure). Do not deploy it: the subscription refuses Synapse.

## Docker in WSL (needed only to build the pipeline image)

The subscription refuses ACR Tasks, so the image is built locally. Once per PC, in the Ubuntu (WSL) terminal:

```bash
sudo apt-get update && sudo apt-get install -y docker.io
sudo usermod -aG docker $USER
```

Then run `wsl --shutdown` in PowerShell so the group change applies. Check with `wsl -e docker version`. The image only needs rebuilding when `src/` or the dependencies change.

## Permissions needed

| Script | Caller needs |
|---|---|
| `upload_raw.ps1`, `sync_lake_to_adls.ps1` | Storage Blob Data Contributor on the target containers |
| `deploy_pipeline_job.ps1` | Owner on the resource group (it creates resources and assigns roles); registering `Microsoft.EventGrid` the first time needs Owner or Contributor on the subscription |
| `replay_next_day.ps1` | Contributor (or Container Apps Jobs Operator) on the replay job, Data Factory Reader, Storage Blob Data Reader on `raw` |
| `setup_budget.ps1` | Cost Management Contributor (or Owner) on the scope |
| `configure_analyst_acl.ps1` | Owner or User Access Administrator on the storage account (to assign roles) |
