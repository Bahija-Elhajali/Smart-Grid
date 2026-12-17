
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Clear-Host
$timer = [System.Diagnostics.Stopwatch]::StartNew()

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host " SMART GRID - FINAL DEMONSTRATION" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan

$packages = "org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.hadoop:hadoop-aws:3.3.4"

Write-Host "`n[1/3] KAFKA - THREE TEST SCENARIOS" -ForegroundColor Yellow

powershell -ExecutionPolicy Bypass -File .\demonstration\demo_kafka.ps1

if ($LASTEXITCODE -ne 0) {
    throw "Kafka demonstration failed"
}

Write-Host "`n[2/3] BRONZE - SILVER - MACHINE LEARNING" -ForegroundColor Yellow

docker exec smartgrid-spark-runner /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g --packages $packages /opt/smartgrid/demonstration/trace_mesures.py

if ($LASTEXITCODE -ne 0) {
    throw "Traceability validation failed"
}

Write-Host "`n[3/3] APACHE HUDI - DEDUPLICATION" -ForegroundColor Yellow

docker exec smartgrid-spark-runner /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g --packages $packages /opt/smartgrid/demonstration/trace_doublon.py

if ($LASTEXITCODE -ne 0) {
    throw "Deduplication validation failed"
}

$timer.Stop()

Write-Host "`n==========================================" -ForegroundColor Green
Write-Host " ALL DEMONSTRATION STEPS COMPLETED" -ForegroundColor Green
Write-Host " Duration: $($timer.Elapsed.ToString('mm\:ss'))" -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Green
