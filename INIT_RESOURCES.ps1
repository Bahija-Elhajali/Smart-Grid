
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "SMART GRID - RESOURCE INITIALIZATION" -ForegroundColor Cyan

# 1. KAFKA TOPIC
Write-Host "`n[1/4] Initializing Kafka topic..." -ForegroundColor Yellow

$kafkaReady = $false

for ($i = 0; $i -lt 30; $i++) {

    docker exec smartgrid-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic releves-final --partitions 3 --replication-factor 1

    if ($LASTEXITCODE -eq 0) {
        $kafkaReady = $true
        break
    }

    Write-Host "Waiting for Kafka..."
    Start-Sleep -Seconds 5
}

if (-not $kafkaReady) {
    throw "Kafka initialization failed"
}

Write-Host "KAFKA OK" -ForegroundColor Green

# 2. SILO BUCKET
Write-Host "`n[2/4] Initializing SILO bucket..." -ForegroundColor Yellow

$python = @'
import os
import boto3
from botocore.exceptions import ClientError

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    region_name="us-east-1"
)

bucket = os.environ.get("S3_BUCKET", "smartgrid-final")

try:
    s3.head_bucket(Bucket=bucket)
    print("Existing bucket preserved:", bucket)
except ClientError as e:
    code = e.response["Error"]["Code"]
    if code not in ("404", "NoSuchBucket", "NotFound"):
        raise
    s3.create_bucket(Bucket=bucket)
    print("Bucket created:", bucket)
'@

$python | docker exec -i smartgrid-dashboard-final python -

if ($LASTEXITCODE -ne 0) {
    throw "SILO initialization failed"
}

Write-Host "SILO OK" -ForegroundColor Green

# 3. AIRFLOW ADMIN
Write-Host "`n[3/4] Checking Airflow users..." -ForegroundColor Yellow

$usersJson = docker exec smartgrid-airflow-webserver-pg airflow users list --output json

if ($LASTEXITCODE -ne 0) {
    throw "Cannot list Airflow users"
}

$users = $usersJson | Out-String | ConvertFrom-Json

$admins = @($users | Where-Object {
    $_.roles -match "Admin"
})

if ($admins.Count -gt 0) {

    Write-Host "Existing Airflow administrator preserved."

} else {

    $passwordLine = Get-Content ".env" | Where-Object {
        $_ -match '^AIRFLOW_ADMIN_PASSWORD='
    } | Select-Object -First 1

    if (-not $passwordLine) {
        throw "AIRFLOW_ADMIN_PASSWORD missing in .env"
    }

    $password = $passwordLine.Substring(
        "AIRFLOW_ADMIN_PASSWORD=".Length
    )

    if ([string]::IsNullOrWhiteSpace($password) -or $password -eq "CHANGE_ME") {
        throw "Invalid Airflow administrator password"
    }

    docker exec smartgrid-airflow-webserver-pg airflow users create --username admin --firstname Smart --lastname Grid --role Admin --email admin@example.local --password $password

    if ($LASTEXITCODE -ne 0) {
        throw "Airflow administrator creation failed"
    }

    Write-Host "Airflow administrator created." -ForegroundColor Green
    Write-Host "Username: admin"
    Write-Host "Password: see AIRFLOW_ADMIN_PASSWORD in local .env"
}

Write-Host "AIRFLOW ADMIN OK" -ForegroundColor Green

# 4. WAIT FOR AND ACTIVATE DAG
Write-Host "`n[4/4] Activating Smart Grid DAG..." -ForegroundColor Yellow

$dagReady = $false

for ($i = 0; $i -lt 60; $i++) {

    $dags = docker exec smartgrid-airflow-webserver-pg airflow dags list --output json

    if (($LASTEXITCODE -eq 0) -and (($dags | Out-String) -match '"smart_grid_pipeline"')) {
        $dagReady = $true
        break
    }

    Write-Host "Waiting for Smart Grid DAG..."
    Start-Sleep -Seconds 5
}

if (-not $dagReady) {
    throw "Smart Grid DAG unavailable"
}

docker exec smartgrid-airflow-webserver-pg airflow dags unpause smart_grid_pipeline

if ($LASTEXITCODE -ne 0) {
    throw "DAG activation failed"
}

Write-Host "DAG OK" -ForegroundColor Green

Write-Host "`n====================================" -ForegroundColor Green
Write-Host " ALL RESOURCES INITIALIZED"
Write-Host "====================================" -ForegroundColor Green
