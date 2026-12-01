<#
Simulates the shop delivering its next daily extract, then follows the pipeline it triggers.

  1. Starts the Container Apps job caj-depi-retail-replay (retail-dwh replay), which writes
     raw/extracts/<next day>/ (9 files as of the end of that day) and then _ready.json.
  2. Data Factory's storage event trigger TR_Raw_Extract_Ready sees _ready.json and starts
     PL_Retail_EndToEnd: Python job -> curated -> warehouse load.
  3. This script prints what happened that day and follows the pipeline run to the end.

The first call releases the base extract (history up to 31 Jul 2018); each later call one day.

Usage:
  .\azure\replay_next_day.ps1                 # next day, follow the pipeline
  .\azure\replay_next_day.ps1 -NoFollow       # next day, return as soon as it has landed
  .\azure\replay_next_day.ps1 -Reset          # remove the daily extracts: back to 31 Jul 2018 (rehearsals)
#>
param(
    [switch]$Reset,
    [switch]$NoFollow,
    [string]$ResourceGroup = "rg-depi-retail-dev",
    [string]$Job = "caj-depi-retail-replay",
    [string]$StorageAccount = "depiretaildata2026",
    [string]$DataFactory = "adf-depi-retail-2026"
)
$ErrorActionPreference = "Continue"

function Invoke-Az {
    $out = & az @args
    if ($LASTEXITCODE -ne 0) { throw "az $($args -join ' ') failed (exit $LASTEXITCODE)" }
    return $out
}

$started = (Get-Date).ToUniversalTime()
$startArgs = @("containerapp", "job", "start", "-g", $ResourceGroup, "-n", $Job, "--query", "name", "-o", "tsv", "--only-show-errors")
if ($Reset) {
    # Overriding one setting replaces the whole container definition, so all of it is passed.
    $image = Invoke-Az containerapp job show -g $ResourceGroup -n $Job --query "properties.template.containers[0].image" -o tsv --only-show-errors
    $startArgs += @("--image", $image, "--cpu", "1", "--memory", "2Gi", "--command", "retail-dwh", "--args", "replay",
                    "--env-vars", "STORAGE_ACCOUNT=$StorageAccount", "REPLAY_RESET=true")
}
$execution = Invoke-Az @startArgs
Write-Host "Replay job started: $execution"
do {
    Start-Sleep -Seconds 5
    $status = Invoke-Az containerapp job execution show -g $ResourceGroup -n $Job --job-execution-name $execution --query properties.status -o tsv --only-show-errors
    Write-Host "  replay: $status"
} while ($status -in "Running", "Processing", "")
if ($status -ne "Succeeded") { throw "Replay job ended $status. See Log Analytics (ContainerAppConsoleLogs_CL) for its output." }

# The newest complete extract and what happened on that day.
$names = @(Invoke-Az storage blob list --account-name $StorageAccount -c raw --prefix extracts/ --auth-mode login --query "[].name" -o tsv)
$ready = $names | Where-Object { $_ -like "*/_ready.json" } | Sort-Object | Select-Object -Last 1
$tmp = New-TemporaryFile
Invoke-Az storage blob download --account-name $StorageAccount -c raw -n $ready -f $tmp --auth-mode login --no-progress --only-show-errors -o none
$info = Get-Content $tmp -Raw | ConvertFrom-Json
Remove-Item $tmp
Write-Host ""
Write-Host "Extract $($info.extract_date) ($($info.kind)) landed in raw/extracts/$($info.extract_date)/"
if ($Reset) { Write-Host "  daily extracts removed; the platform goes back to $($info.extract_date)" }
else {
    $a = $info.activity_that_day
    Write-Host ("  that day: {0} orders placed, {1} approved, {2} shipped, {3} delivered, {4} reviews written" -f `
        $a.orders_placed, $a.orders_approved, $a.orders_shipped, $a.orders_delivered, $a.reviews_written)
    Write-Host ("  extract holds {0} orders, {1} order items" -f $info.rows.'olist_orders_dataset.csv',$info.rows.'olist_order_items_dataset.csv')
}
if ($NoFollow) { exit 0 }

# Follow the pipeline run started by the storage event trigger.
Write-Host ""
Write-Host "Waiting for Data Factory (trigger TR_Raw_Extract_Ready) ..."
$runId = $null; $last = ""; $deadline = (Get-Date).AddMinutes(20)
while ((Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 10
    $now = (Get-Date).ToUniversalTime().AddMinutes(1).ToString("yyyy-MM-ddTHH:mm:ssZ")
    $runs = (Invoke-Az datafactory pipeline-run query-by-factory -g $ResourceGroup --factory-name $DataFactory `
        --last-updated-after $started.ToString("yyyy-MM-ddTHH:mm:ssZ") --last-updated-before $now -o json --only-show-errors) |
        Out-String | ConvertFrom-Json
    $run = $runs.value | Where-Object { $_.pipelineName -eq "PL_Retail_EndToEnd" -and $_.invokedBy.name -eq "TR_Raw_Extract_Ready" } |
        Sort-Object runStart | Select-Object -Last 1
    if (-not $run) { continue }
    if ($run.status -ne $last) { Write-Host ("  pipeline {0}: {1}" -f $run.runId, $run.status); $last = $run.status }
    if ($run.status -in "Succeeded", "Failed", "Cancelled") {
        Write-Host ("Pipeline {0} in {1:N0} s. Details: Data Factory Studio -> Monitor, or audit/adf/runs/{2}.json" -f `
            $run.status, ($run.durationInMs / 1000), $run.runId)
        exit 0
    }
}
Write-Host "Still running after 20 minutes; check Data Factory Studio -> Monitor."
