
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "Checking Airflow pipeline status..."

$containers = docker ps -a --format "{{.Names}}"

if ($LASTEXITCODE -ne 0) {
    throw "Cannot check Docker containers."
}

if ($containers -notcontains "smartgrid-airflow-webserver-pg") {
    Write-Host "First installation detected." -ForegroundColor Green
    exit 0
}

$running = docker inspect --format '{{.State.Running}}' smartgrid-airflow-webserver-pg

if ($LASTEXITCODE -ne 0) {
    throw "Cannot inspect Airflow container."
}

if ($running -ne "true") {

    $scheduler = docker ps --format "{{.Names}}"

    if ($LASTEXITCODE -ne 0) {
        throw "Cannot check Airflow scheduler."
    }

    if ($scheduler -contains "smartgrid-airflow-scheduler-pg") {
        throw "Scheduler running but webserver unavailable. Cannot verify pipeline status."
    }

    Write-Host "Airflow is stopped." -ForegroundColor Green
    exit 0
}

$runsJson = docker exec smartgrid-airflow-webserver-pg airflow dags list-runs -d smart_grid_pipeline --output json

if ($LASTEXITCODE -ne 0) {
    throw "Cannot verify pipeline status."
}

$runs = $runsJson | Out-String | ConvertFrom-Json

$active = @($runs | Where-Object {
    $_.state -in @("running", "queued")
})

if ($active.Count -gt 0) {

    Write-Host "WARNING: ACTIVE PIPELINE DETECTED" -ForegroundColor Red

    $active | Format-Table run_id, state

    Write-Host "Wait until the pipeline finishes."
    exit 1
}

Write-Host "NO ACTIVE PIPELINE - SAFE TO CONTINUE" -ForegroundColor Green

exit 0
