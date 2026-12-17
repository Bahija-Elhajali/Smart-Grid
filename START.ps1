
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Clear-Host

Write-Host "============================================" -ForegroundColor Cyan
Write-Host "        SMART GRID - BIG DATA PLATFORM"
Write-Host "             AUTOMATIC STARTUP"
Write-Host "============================================" -ForegroundColor Cyan

function Invoke-InitScript {
    param([string]$Name)

    powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot $Name)

    if ($LASTEXITCODE -ne 0) {
        throw "$Name failed"
    }
}

# 1. Docker verification
Write-Host "`n[1/10] Checking Docker..." -ForegroundColor Yellow

docker info --format "{{.ServerVersion}}"

if ($LASTEXITCODE -ne 0) {
    throw "Start Docker Desktop first."
}

docker compose version

if ($LASTEXITCODE -ne 0) {
    throw "Docker Compose unavailable."
}

# 2. Pipeline protection
Write-Host "`n[2/10] Checking pipeline safety..." -ForegroundColor Yellow

Invoke-InitScript "CHECK_PIPELINE.ps1"

# 3. Environment
Write-Host "`n[3/10] Preparing environment..." -ForegroundColor Yellow

Invoke-InitScript "INIT_ENV.ps1"

# 4. Dataset
Write-Host "`n[4/10] Preparing dataset..." -ForegroundColor Yellow

Invoke-InitScript "INIT_DATA.ps1"

# 5. Docker services
Write-Host "`n[5/10] Building and starting services..." -ForegroundColor Yellow

Invoke-InitScript "CHECK_PIPELINE.ps1"

docker compose up -d --build

if ($LASTEXITCODE -ne 0) {
    throw "Docker startup failed."
}

# 6. Service readiness
Write-Host "`n[6/10] Waiting for services..." -ForegroundColor Yellow

$urls = @(
    "http://localhost:9000/minio/health/live",
    "http://localhost:8084/health",
    "http://localhost:8502/_stcore/health",
    "http://localhost:8080"
)

foreach ($url in $urls) {

    $ready = $false

    for ($i = 0; $i -lt 60; $i++) {

        try {
            $response = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 5

            if ($response.StatusCode -eq 200) {
                $ready = $true
                break
            }

        } catch {
            # Service is not ready yet
        }

        Start-Sleep -Seconds 5
    }

    if (-not $ready) {
        throw "Service unavailable: $url"
    }

    Write-Host "READY: $url" -ForegroundColor Green
}

# 7. Resources
Write-Host "`n[7/10] Initializing resources..." -ForegroundColor Yellow

Invoke-InitScript "INIT_RESOURCES.ps1"

# 8. Initial ingestion
Write-Host "`n[8/10] Initializing Kafka data..." -ForegroundColor Yellow

Invoke-InitScript "INIT_INGESTION.ps1"

# 9. Airflow pipeline
Write-Host "`n[9/10] Initializing pipeline..." -ForegroundColor Yellow

Invoke-InitScript "INIT_PIPELINE.ps1"

# 10. Final status
Write-Host "`n[10/10] Checking services..." -ForegroundColor Yellow

docker compose ps

if ($LASTEXITCODE -ne 0) {
    throw "Service verification failed."
}

Write-Host "`n============================================" -ForegroundColor Green
Write-Host "        SMART GRID PLATFORM STARTED"
Write-Host "============================================" -ForegroundColor Green

Write-Host "`nDashboard : http://localhost:8502"
Write-Host "Airflow   : http://localhost:8084"
Write-Host "Spark     : http://localhost:8080"
Write-Host "SILO      : http://localhost:9001"

Write-Host "`nFor a first installation:"
Write-Host "Wait for all Airflow tasks to succeed."
Write-Host "Airflow username: admin"
Write-Host "Initial password: AIRFLOW_ADMIN_PASSWORD in .env"

Write-Host "`nFor an existing installation:"
Write-Host "Existing data and accounts are preserved."
Write-Host "Use RUN_PIPELINE.bat to process data again."

Start-Process "http://localhost:8502"
Start-Process "http://localhost:8084"
Start-Process "http://localhost:8080"
Start-Process "http://localhost:9001"
