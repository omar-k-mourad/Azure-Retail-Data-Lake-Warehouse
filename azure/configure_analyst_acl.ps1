<#
Grants an analyst principal READ-ONLY access to the curated zone only.

Layout in this project: separate ADLS Gen2 containers raw / processed / curated / audit.

Mode "rbac" (default, recommended): assigns "Storage Blob Data Reader" scoped to the
curated CONTAINER. The analyst can list/read curated, cannot write anywhere, and has no
data access to raw/processed/audit. Free; no extra resources.

Mode "acl": POSIX ACLs on the curated filesystem (r-x, inherited by new files). Use this
only when the analyst has NO data-plane RBAC role at all, because RBAC grants bypass ACLs.

Fixes vs. the earlier template: the earlier script targeted a non-existent "retail"
container and used "$AnalystGroupObjectId:r-x", which PowerShell parses as a
scope-qualified variable (parse error). Variables are now written as ${Name}.

Usage:
  .\azure\configure_analyst_acl.ps1 -AnalystObjectId <objectId> [-PrincipalType ServicePrincipal|User|Group] [-Mode rbac|acl]
#>
param(
    [string]$StorageAccount = "depiretaildata2026",
    [string]$ResourceGroup = "rg-depi-retail-dev",
    [string]$CuratedContainer = "curated",
    [Parameter(Mandatory = $true)][string]$AnalystObjectId,
    [ValidateSet("ServicePrincipal", "User", "Group")][string]$PrincipalType = "ServicePrincipal",
    [ValidateSet("rbac", "acl")][string]$Mode = "rbac"
)
$ErrorActionPreference = "Stop"
if (-not (Get-Command az -ErrorAction SilentlyContinue)) { throw "Azure CLI (az) is required." }

$accountId = az storage account show -n $StorageAccount -g $ResourceGroup --query id -o tsv
if ($LASTEXITCODE -ne 0 -or -not $accountId) { throw "Storage account $StorageAccount not found in $ResourceGroup." }
$containerScope = "${accountId}/blobServices/default/containers/${CuratedContainer}"

if ($Mode -eq "rbac") {
    # Refuse to proceed if the analyst already has a broader data role (would defeat isolation).
    $broader = az role assignment list --assignee $AnalystObjectId --all `
        --query "[?contains(roleDefinitionName, 'Storage Blob Data') && !contains(scope, '/containers/')].{role:roleDefinitionName, scope:scope}" -o json | ConvertFrom-Json
    if ($broader) {
        $broader | Format-Table | Out-String | Write-Warning
        throw "Analyst already holds a storage data role above container scope; remove it first."
    }
    az role assignment create --assignee-object-id $AnalystObjectId --assignee-principal-type $PrincipalType `
        --role "Storage Blob Data Reader" --scope $containerScope --only-show-errors -o none
    if ($LASTEXITCODE -ne 0) { throw "Role assignment failed (you need Owner or User Access Administrator)." }
    Write-Host "Granted Storage Blob Data Reader on container '${CuratedContainer}' only."
}
else {
    $principalTag = if ($PrincipalType -eq "Group") { "group" } else { "user" }
    $entry = "${principalTag}:${AnalystObjectId}:r-x"
    az storage fs access update-recursive --account-name $StorageAccount --file-system $CuratedContainer `
        --path "/" --acl "${entry},default:${entry},mask::r-x,default:mask::r-x" --auth-mode login -o none
    if ($LASTEXITCODE -ne 0) { throw "Failed to set curated ACL." }
    Write-Host "ACL r-x (with default/inherited entry) applied to ${CuratedContainer}."
}
Write-Host "Validate with: .venv\Scripts\python.exe scripts\security_test.py"
Write-Host "RBAC propagation can take up to ~5 minutes before the positive read test passes."
