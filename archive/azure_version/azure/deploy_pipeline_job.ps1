<#
Deploys the cloud processing path: the Python pipeline as an Azure Container Apps job,
orchestrated and scheduled by Data Factory, with logs and failure alerts in Azure Monitor.

  Replay job caj-depi-retail-replay (retail-dwh replay: source -> raw/extracts/<day>/, the simulated shop)
  ADF trigger (extract landed, or daily 02:00 UTC) -> PL_Retail_EndToEnd
     -> Container Apps job caj-depi-retail-pipeline  (retail-dwh run-lake: raw -> processed -> curated, in ADLS)
     -> copy curated to Azure SQL + swap (only when curated changed)
     -> success record / alert blob; failed runs e-mail the team (metric alert)

Safe to re-run: existing resources are kept, the image is rebuilt and both jobs updated.
Needs: az login (Owner on the subscription) and Docker Engine in WSL (ACR Tasks are refused
on Azure for Students, so the image is built locally; see azure/README.md).

Usage:
  .\azure\deploy_pipeline_job.ps1 -AlertEmail you@example.com
  .\azure\deploy_pipeline_job.ps1 -SkipBuild            # only re-apply ADF / roles / monitoring
#>
param(
    [string]$ResourceGroup = "rg-depi-retail-dev",
    [string]$Location = "uaenorth",
    [string]$StorageAccount = "depiretaildata2026",
    [string]$Registry = "acrdepiretail2026",
    [string]$Workspace = "log-depi-retail",
    [string]$Environment = "cae-depi-retail",
    [string]$Job = "caj-depi-retail-pipeline",
    [string]$ReplayJob = "caj-depi-retail-replay",
    [string]$DataFactory = "adf-depi-retail-2026",
    [string]$ImageName = "retail-pipeline",
    [string]$AlertEmail = "",
    [switch]$SkipBuild,
    [switch]$NoTriggerStart
)
# "Continue": in Windows PowerShell any stderr line from az (even an expected "not found")
# would otherwise abort the script. Failures are caught by exit code in Invoke-Az instead.
$ErrorActionPreference = "Continue"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Invoke-Az {
    # Runs az with the given arguments; throws on a non-zero exit code.
    $out = & az @args
    if ($LASTEXITCODE -ne 0) { throw "az $($args -join ' ') failed (exit $LASTEXITCODE)" }
    return $out
}
function Test-AzResource([string]$Id) {
    & az resource show --ids $Id --only-show-errors -o none 2>$null
    return ($LASTEXITCODE -eq 0)
}
function Grant-Role([string]$Principal, [string]$Role, [string]$Scope) {
    # No parentheses in --query: az.cmd on Windows mangles them (e.g. "length(@)").
    $existing = Invoke-Az role assignment list --assignee $Principal --role $Role --scope $Scope --query "[].id" -o tsv
    if (-not $existing) {
        Invoke-Az role assignment create --assignee-object-id $Principal --assignee-principal-type ServicePrincipal `
            --role $Role --scope $Scope --only-show-errors -o none
        Write-Host "  granted $Role on $(Split-Path -Leaf $Scope)"
    } else { Write-Host "  has $Role on $(Split-Path -Leaf $Scope)" }
}

Invoke-Az extension add --name containerapp --upgrade --only-show-errors -o none
$sub = Invoke-Az account show --query id -o tsv
$rgId = "/subscriptions/$sub/resourceGroups/$ResourceGroup"
$storageId = "$rgId/providers/Microsoft.Storage/storageAccounts/$StorageAccount"
$jobId = "$rgId/providers/Microsoft.App/jobs/$Job"

# 1. Container registry (Basic) and image ---------------------------------------------
Write-Host "1. Registry and image"
if (-not (Test-AzResource "$rgId/providers/Microsoft.ContainerRegistry/registries/$Registry")) {
    Invoke-Az acr create -g $ResourceGroup -n $Registry -l $Location --sku Basic --admin-enabled false --only-show-errors -o none
}
$loginServer = Invoke-Az acr show -n $Registry --query loginServer -o tsv
$tag = (git rev-parse --short HEAD).Trim()
if (git status --porcelain -- src pyproject.toml Dockerfile) { $tag = "$tag-dirty-" + (Get-Date -Format "yyyyMMddHHmm") }
$image = "$loginServer/${ImageName}:$tag"
if ($SkipBuild) {
    $image = Invoke-Az containerapp job show -g $ResourceGroup -n $Job --query "properties.template.containers[0].image" -o tsv
    Write-Host "  build skipped; job keeps $image"
} else {
    # ACR Tasks (az acr build) are refused on Azure for Students, so the image is built with
    # Docker Engine inside WSL and pushed with a short-lived Entra ID token (no admin user).
    & wsl -e docker version --format "{{.Server.Version}}" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Docker is not reachable in WSL. Install it (see azure/README.md) and run 'wsl --shutdown' once." }
    $context = (& wsl -e wslpath -a ($root -replace '\\', '/')).Trim()
    $token = Invoke-Az acr login -n $Registry --expose-token --query accessToken -o tsv
    # Hand the token to WSL in an environment variable: piping it from Windows PowerShell adds
    # a BOM and CRLF, which corrupt it. WSLENV shares ACR_TOKEN with this one wsl call only.
    $env:ACR_TOKEN = $token; $env:WSLENV = "ACR_TOKEN"
    try {
        & wsl -e sh -c "printf %s `"`$ACR_TOKEN`" | docker login $loginServer -u 00000000-0000-0000-0000-000000000000 --password-stdin"
        if ($LASTEXITCODE -ne 0) { throw "docker login to $loginServer failed" }
    } finally { Remove-Item Env:ACR_TOKEN, Env:WSLENV -ErrorAction SilentlyContinue }
    try {
        & wsl -e docker build --platform linux/amd64 --label "org.opencontainers.image.revision=$tag" `
            -t $image -t "$loginServer/${ImageName}:latest" $context
        if ($LASTEXITCODE -ne 0) { throw "docker build failed" }
        foreach ($t in $image, "$loginServer/${ImageName}:latest") {
            & wsl -e docker push $t
            if ($LASTEXITCODE -ne 0) { throw "docker push $t failed" }
        }
    } finally {
        & wsl -e docker logout $loginServer | Out-Null   # do not keep the registry token in WSL
    }
    Write-Host "  built and pushed $image"
}

# 2. Log Analytics workspace and Container Apps environment -------------------------------
Write-Host "2. Log Analytics and Container Apps environment"
if (-not (Test-AzResource "$rgId/providers/Microsoft.OperationalInsights/workspaces/$Workspace")) {
    Invoke-Az monitor log-analytics workspace create -g $ResourceGroup -n $Workspace -l $Location --retention-time 30 --only-show-errors -o none
}
$lawId = Invoke-Az monitor log-analytics workspace show -g $ResourceGroup -n $Workspace --query id -o tsv
if (-not (Test-AzResource "$rgId/providers/Microsoft.App/managedEnvironments/$Environment")) {
    $lawCustomerId = Invoke-Az monitor log-analytics workspace show -g $ResourceGroup -n $Workspace --query customerId -o tsv
    $lawKey = Invoke-Az monitor log-analytics workspace get-shared-keys -g $ResourceGroup -n $Workspace --query primarySharedKey -o tsv
    # WorkloadProfiles with only the serverless Consumption profile: pay per use, supports jobs.
    # (Recent CLI versions default to "Express" environments, which cannot host jobs.)
    Invoke-Az containerapp env create -g $ResourceGroup -n $Environment -l $Location --environment-mode WorkloadProfiles `
        --logs-workspace-id $lawCustomerId --logs-workspace-key $lawKey --only-show-errors -o none
}
$envMode = Invoke-Az containerapp env show -g $ResourceGroup -n $Environment --query properties.environmentMode -o tsv --only-show-errors
if ($envMode -eq "Express") { throw "$Environment is an Express environment (no jobs). Delete it and re-run this script." }

# 3. The job ------------------------------------------------------------------------------
Write-Host "3. Container Apps job $Job"
# Created with a public placeholder image first, then linked to the registry through its own
# identity, then switched to the real image. (Letting the CLI do all three in one create call
# failed with InternalServerError, leaving a job without registry access.)
if (-not (Test-AzResource $jobId)) {
    Invoke-Az containerapp job create -g $ResourceGroup -n $Job --environment $Environment `
        --trigger-type Manual --replica-timeout 1800 --replica-retry-limit 0 --parallelism 1 --replica-completion-count 1 `
        --image mcr.microsoft.com/k8se/quickstart:latest --cpu 1 --memory 2Gi --env-vars "STORAGE_ACCOUNT=$StorageAccount" `
        --mi-system-assigned --only-show-errors -o none
}
$jobPrincipal = Invoke-Az containerapp job show -g $ResourceGroup -n $Job --query identity.principalId -o tsv
Grant-Role $jobPrincipal "AcrPull" (Invoke-Az acr show -n $Registry --query id -o tsv)
Invoke-Az containerapp job registry set -g $ResourceGroup -n $Job --server $loginServer --identity system --only-show-errors -o none
if (-not $SkipBuild) {
    Invoke-Az containerapp job update -g $ResourceGroup -n $Job --image $image --only-show-errors -o none
}

# 3b. The replay job: same image, plays the shop releasing one day of Olist history -------
Write-Host "3b. Replay job $ReplayJob and the source container"
$replayId = "$rgId/providers/Microsoft.App/jobs/$ReplayJob"
if (-not (Test-AzResource $replayId)) {
    Invoke-Az containerapp job create -g $ResourceGroup -n $ReplayJob --environment $Environment `
        --trigger-type Manual --replica-timeout 900 --replica-retry-limit 0 --parallelism 1 --replica-completion-count 1 `
        --image mcr.microsoft.com/k8se/quickstart:latest --cpu 1 --memory 2Gi --env-vars "STORAGE_ACCOUNT=$StorageAccount" `
        --mi-system-assigned --only-show-errors -o none
}
$replayPrincipal = Invoke-Az containerapp job show -g $ResourceGroup -n $ReplayJob --query identity.principalId -o tsv
Grant-Role $replayPrincipal "AcrPull" (Invoke-Az acr show -n $Registry --query id -o tsv)
Invoke-Az containerapp job registry set -g $ResourceGroup -n $ReplayJob --server $loginServer --identity system --only-show-errors -o none
$replayImage = Invoke-Az containerapp job show -g $ResourceGroup -n $ReplayJob --query "properties.template.containers[0].image" -o tsv
if ($replayImage -ne $image) {
    Invoke-Az containerapp job update -g $ResourceGroup -n $ReplayJob --image $image --command retail-dwh --args replay --only-show-errors -o none
}
# The source container holds the full Olist dataset (the shop's system), copied once from
# the 9 original files at the top of raw. Server-side copies: nothing passes through this PC.
Invoke-Az storage container create --account-name $StorageAccount -n source --auth-mode login --only-show-errors -o none
$present = @(Invoke-Az storage blob list --account-name $StorageAccount -c source --auth-mode login --query "[].name" -o tsv)
$originals = @(Invoke-Az storage blob list --account-name $StorageAccount -c raw --auth-mode login --delimiter "/" --query "[].name" -o tsv) |
    Where-Object { $_ -like "*.csv" }
foreach ($name in $originals) {
    if ($present -notcontains $name) {
        Invoke-Az storage blob copy start --account-name $StorageAccount --destination-container source --destination-blob $name `
            --source-container raw --source-blob $name --auth-mode login --only-show-errors -o none
        Write-Host "  copied $name to source"
    }
}

# 4. Least-privilege access ---------------------------------------------------------------
Write-Host "4. Role assignments"
$containers = "$storageId/blobServices/default/containers"
Grant-Role $jobPrincipal "Storage Blob Data Reader" "$containers/raw"          # the pipeline never writes raw
foreach ($c in "processed", "curated", "audit") { Grant-Role $jobPrincipal "Storage Blob Data Contributor" "$containers/$c" }
Grant-Role $replayPrincipal "Storage Blob Data Reader" "$containers/source"    # the replay is the only writer of raw
Grant-Role $replayPrincipal "Storage Blob Data Contributor" "$containers/raw"
$adfPrincipal = Invoke-Az datafactory show -g $ResourceGroup -n $DataFactory --query identity.principalId -o tsv
Grant-Role $adfPrincipal "Container Apps Jobs Operator" $jobId                 # start and read the job only

# 5. Data Factory: dataset, pipeline, schedule --------------------------------------------
Write-Host "5. Data Factory definitions"
$marker = Invoke-Az storage blob exists --account-name $StorageAccount -c audit -n adf/last_warehouse_load.json --auth-mode login --query exists -o tsv
if ($marker -ne "true") {
    $tmp = New-TemporaryFile
    '{"curated_run_id":"none","note":"initial marker: forces the first warehouse load"}' | Set-Content -Encoding ascii $tmp
    Invoke-Az storage blob upload --account-name $StorageAccount -c audit -n adf/last_warehouse_load.json -f $tmp --auth-mode login --only-show-errors -o none
    Remove-Item $tmp
}
Invoke-Az datafactory dataset create -g $ResourceGroup --factory-name $DataFactory -n DS_AuditJson --properties "@adf/dataset/DS_AuditJson.json" --only-show-errors -o none
Invoke-Az datafactory pipeline create -g $ResourceGroup --factory-name $DataFactory -n PL_Retail_EndToEnd `
    --pipeline "@adf/pipeline/PL_Retail_EndToEnd.json" --only-show-errors -o none
# The storage event trigger needs the Event Grid resource provider on the subscription.
if ((Invoke-Az provider show -n Microsoft.EventGrid --query registrationState -o tsv) -ne "Registered") {
    Invoke-Az provider register -n Microsoft.EventGrid --wait -o none
}
foreach ($trigger in "TR_Daily_0200_UTC", "TR_Raw_Extract_Ready") {
    # A trigger must be stopped before it can be changed.
    $state = & az datafactory trigger show -g $ResourceGroup --factory-name $DataFactory -n $trigger --query properties.runtimeState -o tsv 2>$null
    if ($state -eq "Started") { Invoke-Az datafactory trigger stop -g $ResourceGroup --factory-name $DataFactory -n $trigger -o none }
    Invoke-Az datafactory trigger create -g $ResourceGroup --factory-name $DataFactory -n $trigger `
        --properties "@adf/trigger/$trigger.json" --only-show-errors -o none
    if (-not $NoTriggerStart) {
        Invoke-Az datafactory trigger start -g $ResourceGroup --factory-name $DataFactory -n $trigger -o none
        Write-Host "  trigger $trigger started"
    }
}

# 6. Monitoring: Data Factory logs next to the job logs, and an e-mail on any failed run ---
Write-Host "6. Monitoring"
$adfId = "$rgId/providers/Microsoft.DataFactory/factories/$DataFactory"
$diag = Invoke-Az monitor diagnostic-settings list --resource $adfId --query "[].name" -o tsv
if ($diag -notcontains "to-log-analytics") {
    # JSON goes through a file: inline JSON loses its quotes on the way through az.cmd.
    $logsFile = New-TemporaryFile
    [IO.File]::WriteAllText($logsFile, '[{"category":"PipelineRuns","enabled":true},{"category":"ActivityRuns","enabled":true},{"category":"TriggerRuns","enabled":true}]')
    try {
        Invoke-Az monitor diagnostic-settings create -n to-log-analytics --resource $adfId --workspace $lawId `
            --export-to-resource-specific true --logs "@$logsFile" --only-show-errors -o none
    } finally { Remove-Item $logsFile }
}
if ($AlertEmail) {
    Invoke-Az monitor action-group create -g $ResourceGroup -n ag-depi-retail --short-name depiretail `
        --action email team $AlertEmail --only-show-errors -o none
    $agId = Invoke-Az monitor action-group show -g $ResourceGroup -n ag-depi-retail --query id -o tsv
    Invoke-Az monitor metrics alert create -g $ResourceGroup -n alert-adf-pipeline-failed --scopes $adfId `
        --condition "total PipelineFailedRuns > 0" --window-size 5m --evaluation-frequency 5m --severity 2 `
        --description "A Data Factory pipeline run failed (Python job, quality gate or warehouse load). See ADF Monitor and audit/alerts." `
        --action $agId --only-show-errors -o none
    Write-Host "  failure alerts e-mail $AlertEmail"
}

Write-Host "`nDone. Image: $image"
Write-Host "Run now:  .\.venv\Scripts\python.exe scripts\run_adf_pipeline.py"
Write-Host "Replay:   .\azure\replay_next_day.ps1   (releases one day; the event trigger starts the pipeline)"
