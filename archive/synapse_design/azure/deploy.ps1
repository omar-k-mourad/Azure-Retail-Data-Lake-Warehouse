param(
 [Parameter(Mandatory=$true)][string]$ResourceGroup,
 [Parameter(Mandatory=$true)][string]$Location,
 [Parameter(Mandatory=$true)][string]$StorageAccount,
 [Parameter(Mandatory=$true)][string]$WorkspaceName,
 [Parameter(Mandatory=$true)][string]$SqlAdminLogin,
 [Parameter(Mandatory=$true)][securestring]$SqlAdminPassword,
 [switch]$DeployDedicatedSqlPool
)
$ErrorActionPreference = "Stop"
$ptr=[Runtime.InteropServices.Marshal]::SecureStringToBSTR($SqlAdminPassword)
try { $plain=[Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr) } finally { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr) }
az group create --name $ResourceGroup --location $Location -o none
if ($LASTEXITCODE -ne 0) { throw "Resource group creation failed" }
$deployPool = $DeployDedicatedSqlPool.IsPresent.ToString().ToLowerInvariant()
az deployment group create --resource-group $ResourceGroup --template-file (Join-Path $PSScriptRoot "main.bicep") --parameters storageAccountName=$StorageAccount workspaceName=$WorkspaceName location=$Location sqlAdminLogin=$SqlAdminLogin sqlAdminPassword=$plain deployDedicatedSqlPool=$deployPool
if ($LASTEXITCODE -ne 0) { throw "Bicep deployment failed" }
$plain=$null
