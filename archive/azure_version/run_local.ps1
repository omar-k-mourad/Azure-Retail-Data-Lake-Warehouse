# Local pipeline + tests (no Azure). For the full cloud cycle use:
#   .\.venv\Scripts\python.exe scripts\orchestrate.py
$ErrorActionPreference = "Stop"
$Root = Get-Location
if (!(Test-Path ".venv\Scripts\python.exe")) { py -3.11 -m venv .venv }
$Python = Join-Path $Root ".venv\Scripts\python.exe"
& $Python -m pip install --upgrade pip
if ($LASTEXITCODE -ne 0) { throw "pip upgrade failed (if .venv was copied from another PC, delete it and rerun)" }
& $Python -m pip install -e ".[dev,analytics]"
if ($LASTEXITCODE -ne 0) { throw "Project dependency installation failed" }
& $Python -m retail_dwh.cli run --archive ".\data\source\archive.zip" --output ".\data\lake" --format "parquet" @args
if ($LASTEXITCODE -eq 2) { throw "Pipeline FAILED_QUALITY: curated not published (last-known-good kept)" }
if ($LASTEXITCODE -ne 0) { throw "Local data pipeline failed" }
& $Python -m pytest -q
if ($LASTEXITCODE -ne 0) { throw "Tests failed; upload was stopped" }
Write-Host "Local pipeline and tests passed. To upload lake outputs, run: .\azure\sync_lake_to_adls.ps1"
