
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "============================================" -ForegroundColor Cyan
Write-Host "       SMART GRID - RUN PIPELINE"
Write-Host "============================================" -ForegroundColor Cyan

$dag = "smart_grid_pipeline"

# Check existing pipeline runs
$runsJson = docker exec smartgrid-airflow-webserver-pg airflow dags list-runs -d $dag --output json

if ($LASTEXITCODE -ne 0) {
    throw "Airflow unavailable. Run START.bat first."
}

$runs = $runsJson | Out-String | ConvertFrom-Json

$active = @($runs | Where-Object {
    $_.state -in @("running", "queued")
})

if ($active.Count -gt 0) {
    Write-Host "A pipeline is already running." -ForegroundColor Yellow
    Start-Process "http://localhost:8084"
    exit 0
}

# Generate unique run ID
$runId = "smartgrid_run_" + (Get-Date -Format "yyyyMMdd_HHmmss")

Write-Host "Starting Smart Grid pipeline..." -ForegroundColor Yellow

docker exec smartgrid-airflow-webserver-pg airflow dags trigger $dag --run-id $runId

if ($LASTEXITCODE -ne 0) {
    throw "Pipeline execution failed to start."
}

Write-Host "`nPIPELINE TRIGGERED SUCCESSFULLY" -ForegroundColor Green
Write-Host "Run ID: $runId"
Write-Host "Follow execution in Airflow."

Start-Process "http://localhost:8084"
