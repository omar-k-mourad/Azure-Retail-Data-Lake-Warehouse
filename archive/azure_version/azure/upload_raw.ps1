<#
One-time upload of the 9 original Olist CSV files to the immutable raw zone.
Layout: <container>/<original file name>.csv (container "raw" in this project).
Existing blobs are never overwritten, so re-running the script is safe.
Usage: .\azure\upload_raw.ps1 [-StorageAccount depiretaildata2026] [-ArchivePath .\data\source\archive.zip]
#>
param(
  [string]$StorageAccount = "depiretaildata2026",
  [string]$Container = "raw",
  [string]$ArchivePath = ".\data\source\archive.zip"
)
$ErrorActionPreference = "Stop"
if (!(Get-Command az -ErrorAction SilentlyContinue)) { throw "Azure CLI (az) is required." }
if (!(Test-Path $ArchivePath)) { throw "Archive not found: $ArchivePath" }
$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("olist-raw-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
  Expand-Archive -LiteralPath $ArchivePath -DestinationPath $tmp -Force
  $files = Get-ChildItem -Path $tmp -Recurse -Filter *.csv
  if ($files.Count -ne 9) { throw "Expected 9 source CSVs; found $($files.Count). Check archive contents." }
  $map = @{
    "olist_customers_dataset.csv"="customers";
    "olist_geolocation_dataset.csv"="geolocation";
    "olist_order_items_dataset.csv"="order_items";
    "olist_order_payments_dataset.csv"="payments";
    "olist_order_reviews_dataset.csv"="reviews";
    "olist_orders_dataset.csv"="orders";
    "olist_products_dataset.csv"="products";
    "olist_sellers_dataset.csv"="sellers";
    "product_category_name_translation.csv"="category_translation"
  }
  foreach ($file in $files) {
    if (!$map.ContainsKey($file.Name)) { throw "Unexpected CSV in archive: $($file.Name)" }
    $blobName = $file.Name
    $exists = az storage blob exists --account-name $StorageAccount --container-name $Container --name $blobName --auth-mode login --query exists -o tsv
    if ($LASTEXITCODE -ne 0) { throw "Could not check raw object $blobName" }
    if ($exists -eq "true") {
      Write-Host "SKIP existing immutable raw object: $blobName"
    } else {
      az storage blob upload --account-name $StorageAccount --container-name $Container --name $blobName --file $file.FullName --auth-mode login --overwrite false --only-show-errors
      if ($LASTEXITCODE -ne 0) { throw "Upload failed for $($file.Name)" }
    }
  }
  Write-Host "Raw zone complete: 9 source CSVs in $StorageAccount/$Container."
} finally {
  Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
}
