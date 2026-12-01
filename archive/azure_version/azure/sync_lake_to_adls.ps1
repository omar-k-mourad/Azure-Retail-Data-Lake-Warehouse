<#
Uploads local lake outputs to ADLS Gen2 (Entra ID auth, no keys).

Publication gate: processed/ and curated/ are uploaded ONLY when the latest local run
manifest says curated_published = true (status SUCCESS / SUCCESS_WITH_WARNINGS).
For SKIPPED_NO_CHANGE, FAILED_QUALITY or FAILED_ERROR runs, only audit evidence is
uploaded, so a failed run can never push stale or partial data to the cloud.
Use -ForceData to upload processed/curated regardless (e.g. first sync on a new machine).

The raw container is never modified. Incremental: a file is uploaded only when its MD5 differs from the
blob's Content-MD5 (set by Azure on upload), so re-running the sync is idempotent and cheap.
Each upload is retried on transient errors.
#>
param(
    [string]$StorageAccount = "depiretaildata2026",
    [string]$OutputPath = ".\data\lake",
    [string]$ProcessedContainer = "processed",
    [string]$CuratedContainer = "curated",
    [string]$AuditContainer = "audit",
    [int]$MaxRetries = 3,
    [switch]$ForceData
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command az -ErrorAction SilentlyContinue)) {
    $default = "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin"
    if (Test-Path "$default\az.cmd") { $env:PATH = "$default;$env:PATH" }
    else { throw "Azure CLI (az) is required. Install it (winget install Microsoft.AzureCLI) and reopen PowerShell." }
}
if (-not (Test-Path -LiteralPath $OutputPath)) {
    throw "Output path not found: $OutputPath. Run the local pipeline first."
}
$resolvedOutput = (Resolve-Path -LiteralPath $OutputPath).Path

$account = az account show --query name -o tsv 2>$null
if ($LASTEXITCODE -ne 0 -or -not $account) { throw "Not logged in. Run az login and select Azure for Students." }

$manifestPath = Join-Path $resolvedOutput "run_manifest.json"
if (-not (Test-Path $manifestPath)) { throw "No run_manifest.json in $resolvedOutput. Run the pipeline first." }
$manifest = Get-Content $manifestPath -Raw | ConvertFrom-Json
$uploadData = [bool]$manifest.curated_published -or $ForceData.IsPresent

Write-Host "Azure account   : $account"
Write-Host "Storage account : $StorageAccount"
Write-Host "Latest run      : $($manifest.run_id) [$($manifest.status)]"
Write-Host "Upload data     : $uploadData"

function Invoke-AzWithRetry([string[]]$AzArgs, [string]$What) {
    for ($attempt = 1; $attempt -le $MaxRetries; $attempt++) {
        az @AzArgs --auth-mode login --only-show-errors --output none
        if ($LASTEXITCODE -eq 0) { return }
        Write-Warning "$What failed (attempt $attempt/$MaxRetries)"
        Start-Sleep -Seconds (5 * $attempt)
    }
    throw "$What failed after $MaxRetries attempts."
}

function Confirm-Container([string]$Name) {
    Invoke-AzWithRetry @("storage", "container", "create", "--account-name", $StorageAccount, "--name", $Name) "Create/verify container $Name"
}

function Get-RemoteHashes([string]$Container) {
    # name -> Content-MD5 (base64) that Azure stores for each uploaded blob
    $map = @{}
    $json = az storage blob list --account-name $StorageAccount --container-name $Container `
        --auth-mode login --num-results "*" --query "[].{n:name,h:properties.contentSettings.contentMd5}" -o json --only-show-errors
    if ($LASTEXITCODE -ne 0) { throw "Cannot list container $Container" }
    foreach ($b in ($json | ConvertFrom-Json)) { if ($b.h) { $map[$b.n] = $b.h } }
    return $map
}

function Send-Folder([string]$Folder, [string]$Container, [string]$DestinationPath = "") {
    $source = Join-Path $resolvedOutput $Folder
    if (-not (Test-Path -LiteralPath $source)) { Write-Host "SKIP missing folder: $source"; return 0 }
    $root = (Resolve-Path -LiteralPath $source).Path.TrimEnd('\')
    $files = @(Get-ChildItem -LiteralPath $root -File -Recurse | Where-Object { $_.FullName -notmatch '\\_(staging|previous)_' })
    $remote = Get-RemoteHashes $Container
    $uploaded = 0; $skipped = 0
    foreach ($file in $files) {
        $relative = $file.FullName.Substring($root.Length + 1).Replace('\', '/')
        $blob = if ($DestinationPath) { "$DestinationPath/$relative" } else { $relative }
        $md5 = [System.Security.Cryptography.MD5]::Create()
        $stream = [System.IO.File]::OpenRead($file.FullName)
        try { $hash = [Convert]::ToBase64String($md5.ComputeHash($stream)) } finally { $stream.Dispose(); $md5.Dispose() }
        if ($remote[$blob] -eq $hash) { $skipped++; continue }
        Invoke-AzWithRetry @("storage", "blob", "upload", "--account-name", $StorageAccount,
            "--container-name", $Container, "--name", $blob, "--file", $file.FullName,
            "--overwrite", "true", "--no-progress") "Upload $Container/$blob"
        $uploaded++
    }
    Write-Host ("{0,-11} -> {1,-10} uploaded {2,4}, unchanged (skipped) {3,4}" -f $Folder, "$Container/$DestinationPath", $uploaded, $skipped)
    return $uploaded
}

Write-Host "`nStarting ADLS Gen2 synchronization..."
Confirm-Container $ProcessedContainer
Confirm-Container $CuratedContainer
Confirm-Container $AuditContainer

$processedCount = 0; $curatedCount = 0
if ($uploadData) {
    $processedCount = Send-Folder "processed" $ProcessedContainer
    $curatedCount = Send-Folder "curated" $CuratedContainer
}
else {
    Write-Host "Data upload skipped: latest run did not publish curated data (status $($manifest.status))."
}

foreach ($folder in @("quarantine", "reports", "runs", "state")) {
    [void](Send-Folder $folder $AuditContainer $folder)
}
# Latest manifest at the audit root for quick inspection.
Invoke-AzWithRetry @("storage", "blob", "upload", "--account-name", $StorageAccount, "--container-name", $AuditContainer,
    "--name", "latest/run_manifest.json", "--file", $manifestPath, "--overwrite", "true") "Upload latest manifest"

Write-Host "`nADLS sync completed. Processed files uploaded: $processedCount  Curated files uploaded: $curatedCount. Raw was not modified."
