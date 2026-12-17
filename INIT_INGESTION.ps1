
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "SMART GRID - INITIAL INGESTION" -ForegroundColor Cyan

function Get-KafkaCount {

    $offsets = docker exec smartgrid-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic releves-final

    if ($LASTEXITCODE -ne 0) {
        throw "Cannot read Kafka offsets"
    }

    $total = [long]0
    $partitions = 0

    foreach ($line in $offsets) {
        if ($line -match '^releves-final:\d+:(\d+)$') {
            $total += [long]$Matches[1]
            $partitions++
        }
    }

    if ($partitions -ne 3) {
        throw "Unexpected Kafka partition count"
    }

    return $total
}

$target = 5000
$before = Get-KafkaCount

Write-Host "Current Kafka offsets total: $before"

# Preserve existing data
if ($before -ge $target) {
    Write-Host "Existing Kafka data preserved." -ForegroundColor Green
    exit 0
}

# Detect incomplete initialization
if ($before -gt 0) {
    throw "Partial ingestion detected. Manual verification required."
}

# Wait for MQTT-Kafka bridge subscription
Write-Host "Waiting for MQTT-Kafka bridge..." -ForegroundColor Yellow

$ready = $false

for ($i = 0; $i -lt 60; $i++) {

    $running = docker inspect --format "{{.State.Running}}" smartgrid-mqtt-kafka-bridge
    $logs = docker logs --tail 50 smartgrid-mqtt-kafka-bridge 2>&1 | Out-String

    if (($running -eq "true") -and ($logs -match "Abonnement MQTT.*Granted QoS")) {
        $ready = $true
        break
    }

    Start-Sleep -Seconds 2
}

if (-not $ready) {
    throw "MQTT-Kafka bridge is not ready"
}

Write-Host "BRIDGE READY" -ForegroundColor Green

# Initial data injection
Write-Host "Publishing 5000 measures..." -ForegroundColor Yellow

docker exec -e MQTT_HOST=mqtt -e MQTT_PORT=1883 -e ANOMALY_RATE=0.04 smartgrid-spark-runner python3 -u /opt/smartgrid/ingestion/simulateur.py 0.05 5000

if ($LASTEXITCODE -ne 0) {
    throw "Simulator failed"
}

# Verify Kafka reception
Write-Host "Validating Kafka reception..." -ForegroundColor Yellow

$after = 0

for ($i = 0; $i -lt 120; $i++) {

    $after = Get-KafkaCount

    if ($after -ge $target) {
        break
    }

    Start-Sleep -Seconds 5
}

if ($after -ne $target) {
    throw "Unexpected Kafka offsets total: $after"
}

Write-Host "KAFKA INGESTION SUCCESS" -ForegroundColor Green
Write-Host "Total Kafka offsets: $after"
