<#
Creates (or updates) a monthly cost budget with e-mail alerts at 10/50/80/100 % actual
spend plus a forecast alert. Budgets themselves are free. The project uses 50 USD (half of
the 100 USD Azure for Students credit) on both the resource group and the subscription.

Usage:
  .\azure\setup_budget.ps1 -ContactEmail you@example.com -Amount 50 -Scope subscription
  .\azure\setup_budget.ps1 -ContactEmail you@example.com -Amount 50 -Scope resourcegroup -BudgetName budget-depi-retail-monthly
#>
param(
    [Parameter(Mandatory = $true)][string]$ContactEmail,
    [string]$ResourceGroup = "rg-depi-retail-dev",
    [string]$BudgetName = "budget-depi-retail-monthly",
    [double]$Amount = 50,
    # "subscription" also covers resources outside the project resource group,
    # e.g. the Databricks managed resource group where cluster VMs run.
    [ValidateSet("resourcegroup", "subscription")][string]$Scope = "subscription"
)
$ErrorActionPreference = "Stop"
$sub = az account show --query id -o tsv
if ($LASTEXITCODE -ne 0) { throw "Run az login first." }

$start = (Get-Date -Day 1).ToString("yyyy-MM-01T00:00:00Z")
$end = (Get-Date -Day 1).AddYears(1).ToString("yyyy-MM-01T00:00:00Z")
function Notification($threshold, $type) {
    @{ enabled = $true; operator = "GreaterThanOrEqualTo"; threshold = $threshold
        thresholdType = $type; contactEmails = @($ContactEmail) }
}
$body = @{
    properties = @{
        category = "Cost"; amount = $Amount; timeGrain = "Monthly"
        timePeriod = @{ startDate = $start; endDate = $end }
        notifications = @{
            actual_10   = Notification 10 "Actual"
            actual_50   = Notification 50 "Actual"
            actual_80   = Notification 80 "Actual"
            actual_100  = Notification 100 "Actual"
            forecast_100 = Notification 100 "Forecasted"
        }
    }
} | ConvertTo-Json -Depth 6

$tmp = New-TemporaryFile
Set-Content -Path $tmp -Value $body -Encoding utf8
$scopePath = if ($Scope -eq "subscription") { "subscriptions/$sub" } else { "subscriptions/$sub/resourceGroups/$ResourceGroup" }
$url = "https://management.azure.com/$scopePath/providers/Microsoft.Consumption/budgets/${BudgetName}?api-version=2023-05-01"
az rest --method put --url $url --body "@$tmp" --output none
$code = $LASTEXITCODE
Remove-Item $tmp
if ($code -ne 0) { throw "Budget creation failed." }
Write-Host "Budget '$BudgetName' = $Amount USD/month on scope '$Scope'; alerts at 10/50/80/100% actual and 100% forecast."
