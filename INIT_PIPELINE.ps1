
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "SMART GRID - PIPELINE INITIALIZATION" -ForegroundColor Cyan

$dag = "smart_grid_pipeline"

# Wait for DAG availability
$ready = $false

for ($i = 0; $i -lt 60; $i++) {

    $dags = docker exec smartgrid-airflow-webserver-pg airflow dags list --output json

    if (($LASTEXITCODE -eq 0) -and (($dags | Out-String) -match '"smart_grid_pipeline"')) {
        $ready = $true
        break
    }

    Start-Sleep -Seconds 5
}

if (-not $ready) {
    throw "Smart Grid DAG is not available"
}

# Check existing pipeline runs
$runsJson = docker exec smartgrid-airflow-webserver-pg airflow dags list-runs -d $dag --output json

if ($LASTEXITCODE -ne 0) {
    throw "Cannot check Airflow pipeline history"
}

$runs = $runsJson | Out-String | ConvertFrom-Json

$active = @($runs | Where-Object {
    $_.state -in @("running", "queued")
})

$success = @($runs | Where-Object {
    $_.state -eq "success"
})

if ($active.Count -gt 0) {
    Write-Host "Pipeline already running. No new run triggered." -ForegroundColor Green
    exit 0
}

if ($success.Count -gt 0) {
    Write-Host "Existing successful pipeline preserved." -ForegroundColor Green
    exit 0
}

$runId = "initial_setup_" + (Get-Date -Format "yyyyMMdd_HHmmss")

Write-Host "Starting initial Smart Grid pipeline..." -ForegroundColor Yellow

docker exec smartgrid-airflow-webserver-pg airflow dags trigger $dag --run-id $runId

if ($LASTEXITCODE -ne 0) {
    throw "Pipeline trigger failed"
}

Write-Host "INITIAL PIPELINE TRIGGERED" -ForegroundColor Green
Write-Host "Run ID: $runId"
Write-Host "Follow execution: http://localhost:8084"
