
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "====================================" -ForegroundColor Cyan
Write-Host "       SMART GRID - SHUTDOWN"
Write-Host "====================================" -ForegroundColor Cyan

$confirmation = Read-Host "Stop all services? (Y/N)"

if ($confirmation -ne "Y") {
    Write-Host "Shutdown cancelled."
    exit 0
}

Write-Host "`nChecking pipeline safety..." -ForegroundColor Yellow

powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "CHECK_PIPELINE.ps1")

if ($LASTEXITCODE -ne 0) {
    throw "Shutdown blocked: pipeline active or status unavailable."
}

docker compose stop

if ($LASTEXITCODE -ne 0) {
    throw "Shutdown failed."
}

Write-Host "`nALL SERVICES STOPPED" -ForegroundColor Green
Write-Host "All persistent data has been preserved."
