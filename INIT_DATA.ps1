
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "SMART GRID - DATA INITIALIZATION" -ForegroundColor Cyan

$dataset = Join-Path $PSScriptRoot "data\household_power_consumption.txt"
$zip = Join-Path $PSScriptRoot "data\household_power_consumption.zip"

if ((Test-Path $dataset) -and ((Get-Item $dataset).Length -gt 0)) {
    Write-Host "Existing dataset preserved." -ForegroundColor Green
    exit 0
}

New-Item -ItemType Directory -Path ".\data" -Force | Out-Null

$url = "https://archive.ics.uci.edu/static/public/235/individual+household+electric+power+consumption.zip"

Write-Host "Downloading UCI dataset..." -ForegroundColor Yellow

Invoke-WebRequest -Uri $url -OutFile $zip -UseBasicParsing

Write-Host "Extracting dataset..." -ForegroundColor Yellow

Expand-Archive -Path $zip -DestinationPath ".\data" -Force

if (-not (Test-Path $dataset)) {
    throw "Dataset extraction failed"
}

if ((Get-Item $dataset).Length -eq 0) {
    throw "Dataset is empty"
}

Remove-Item $zip

Write-Host "DATASET READY" -ForegroundColor Green
