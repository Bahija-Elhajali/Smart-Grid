
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (Test-Path ".env") {
    Write-Host "Existing .env preserved." -ForegroundColor Green
    exit 0
}

if (-not (Test-Path ".env.example")) {
    throw ".env.example not found"
}

function New-RandomHex {
    $bytes = New-Object byte[] 32
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $rng.GetBytes($bytes)
        return [BitConverter]::ToString($bytes).Replace("-", "").ToLower()
    } finally {
        $rng.Dispose()
    }
}

function New-FernetKey {
    $bytes = New-Object byte[] 32
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $rng.GetBytes($bytes)
        return [Convert]::ToBase64String($bytes).Replace("+", "-").Replace("/", "_")
    } finally {
        $rng.Dispose()
    }
}

$content = Get-Content ".env.example" -Raw

$content = $content.Replace(
    "MINIO_ROOT_PASSWORD=CHANGE_ME",
    "MINIO_ROOT_PASSWORD=$(New-RandomHex)"
)

$content = $content.Replace(
    "POSTGRES_PASSWORD=CHANGE_ME",
    "POSTGRES_PASSWORD=$(New-RandomHex)"
)

$content = $content.Replace(
    "AIRFLOW_FERNET_KEY=CHANGE_ME",
    "AIRFLOW_FERNET_KEY=$(New-FernetKey)"
)

$content = $content.Replace(
    "AIRFLOW_SECRET_KEY=CHANGE_ME",
    "AIRFLOW_SECRET_KEY=$(New-RandomHex)"
)
$content = $content.Replace(
    "AIRFLOW_ADMIN_PASSWORD=CHANGE_ME",
    "AIRFLOW_ADMIN_PASSWORD=$(New-RandomHex)"
)
if ($content.Contains("CHANGE_ME")) {
    throw "Some configuration values are missing"
}

[System.IO.File]::WriteAllText(
    (Join-Path $PSScriptRoot ".env"),
    $content,
    (New-Object System.Text.UTF8Encoding($false))
)

Write-Host "ENVIRONMENT CONFIGURATION CREATED" -ForegroundColor Green
