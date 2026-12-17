
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

function Get-KafkaCount {
    $lines = docker exec smartgrid-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic releves-final

    if ($LASTEXITCODE -ne 0) {
        throw "Kafka unavailable"
    }

    $total = 0
    $partitions = 0

    foreach ($line in $lines) {
        if ($line -match '^releves-final:\d+:(\d+)$') {
            $total += [long]$Matches[1]
            $partitions++
        }
    }

    if ($partitions -eq 0) {
        throw "Kafka offsets unavailable"
    }

    return $total
}

function Send-Measure($message) {
    $message | docker exec -i smartgrid-mqtt mosquitto_pub -h localhost -p 1883 -t releves/M002 -q 1 -s

    if ($LASTEXITCODE -ne 0) {
        throw "MQTT injection failed"
    }
}

function New-Measure($timestamp, $power, $voltage, $intensity, $label) {
    return ([ordered]@{
        meter_id = "M002"
        revision = 1
        quartier = "Q3"
        timestamp = $timestamp
        active_power = $power
        voltage = $voltage
        intensity = $intensity
        is_anomaly = $label
    } | ConvertTo-Json -Compress)
}

Clear-Host

Write-Host "====================================" -ForegroundColor Cyan
Write-Host " SMART GRID - LIVE DEMONSTRATION"
Write-Host "====================================" -ForegroundColor Cyan

# CHECK AIRFLOW

Write-Host "`nChecking Airflow..."

$runsJson = docker exec smartgrid-airflow-webserver-pg airflow dags list-runs -d smart_grid_pipeline --output json

if ($LASTEXITCODE -ne 0) {
    throw "Airflow unavailable. Run START.bat first."
}

$runs = $runsJson | Out-String | ConvertFrom-Json

$active = @($runs | Where-Object {
    $_.state -in @("running", "queued")
})

if ($active.Count -gt 0) {
    throw "A pipeline is already active. Wait until it finishes."
}

Write-Host "AIRFLOW READY" -ForegroundColor Green

# CHECK BRIDGE

$bridge = docker inspect --format '{{.State.Running}}' smartgrid-mqtt-kafka-bridge

if ($LASTEXITCODE -ne 0 -or $bridge -ne "true") {
    throw "MQTT-Kafka bridge unavailable. Run START.bat first."
}

$logs = docker logs --tail 50 smartgrid-mqtt-kafka-bridge 2>&1 | Out-String

if ($logs -notmatch "Abonnement MQTT.*Granted QoS") {
    throw "MQTT subscription not confirmed."
}

Write-Host "BRIDGE READY" -ForegroundColor Green

# GENERATE NEW TIMESTAMPS

$baseTime = Get-Date
$format = "dd/MM/yyyy HH:mm:ss"

$t1 = $baseTime.ToString($format)
$t2 = $baseTime.AddSeconds(1).ToString($format)
$t3 = $baseTime.AddSeconds(2).ToString($format)

$normal = New-Measure $t1 2.804 235.06 11.6 0
$anomaly = New-Measure $t2 5.491 240.55 4.4 1
$duplicate = New-Measure $t3 3.818 234.84 18.4 0

$before = Get-KafkaCount

Write-Host "`nKafka initial offsets: $before"

# TEST 1 - NORMAL

Write-Host "`n[TEST 1] NORMAL MEASURE" -ForegroundColor Green
Write-Host $normal

Send-Measure $normal
Start-Sleep -Seconds 2

# TEST 2 - ANOMALY

Write-Host "`n[TEST 2] ANOMALY" -ForegroundColor Yellow
Write-Host $anomaly

Send-Measure $anomaly
Start-Sleep -Seconds 2

# TEST 3 - DUPLICATE

Write-Host "`n[TEST 3] DUPLICATE" -ForegroundColor Magenta
Write-Host $duplicate

Send-Measure $duplicate
Start-Sleep -Seconds 2
Send-Measure $duplicate

# KAFKA VERIFICATION

$after = $before

for ($i = 0; $i -lt 12; $i++) {
    Start-Sleep -Seconds 5
    $after = Get-KafkaCount

    if (($after - $before) -ge 4) {
        break
    }
}

$received = $after - $before

Write-Host "`nKafka before: $before"
Write-Host "Kafka after : $after"
Write-Host "New messages: $received"

if ($received -ne 4) {
    throw "Expected exactly 4 new Kafka messages. Inspect the bridge and Kafka before retrying."
}

Write-Host "KAFKA VALIDATION SUCCESS" -ForegroundColor Green

# AIRFLOW

$runId = "demo_live_" + (Get-Date -Format "yyyyMMdd_HHmmss")

Write-Host "`nStarting Airflow pipeline..." -ForegroundColor Cyan

docker exec smartgrid-airflow-webserver-pg airflow dags trigger smart_grid_pipeline --run-id $runId

if ($LASTEXITCODE -ne 0) {
    throw "Airflow trigger failed"
}

Write-Host "`nPIPELINE TRIGGERED" -ForegroundColor Green
Write-Host "Run ID: $runId"

# OPEN INTERFACES

Start-Process "http://localhost:8084"
Start-Process "http://localhost:8080"
Start-Process "http://localhost:9001"
Start-Process "http://localhost:8502"

Write-Host "`n===================================="
Write-Host " EXPECTED DEMONSTRATION RESULTS"
Write-Host "===================================="

Write-Host "Meter          : M002"
Write-Host "District       : Q3"
Write-Host "Normal         : $t1"
Write-Host "Anomaly        : $t2"
Write-Host "Duplicate      : $t3"
Write-Host "Kafka / Bronze : +4 messages"
Write-Host "Silver         : +3 unique measures"
Write-Host "Predictions    : +3 measures"
Write-Host "Anomaly label  : 1 injected anomaly"

Write-Host "`nVerify individual predictions after processing."
Write-Host "Monitor Airflow until all tasks succeed."
