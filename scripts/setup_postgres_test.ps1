param(
    [switch]$StartOnly
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not $StartOnly) {
    & .\scripts\initialize_postgres_test.ps1 -DatabaseName water_monitoring_test
    if (-not $?) {
        throw "Unable to initialize the isolated PostgreSQL test database."
    }
    return
}

$testUrl = "postgresql+psycopg://wm_test:wm_test_only_change_me@127.0.0.1:55432/water_monitoring_test"
$env:DATABASE_URL = $testUrl
& .\.venv\Scripts\python.exe -m alembic upgrade head
if ($LASTEXITCODE -ne 0) {
    throw "Unable to initialize the isolated PostgreSQL test database."
}

Write-Host "Initialized isolated PostgreSQL test database water_monitoring_test."
Write-Host "Use `$env:DATABASE_URL in the current PowerShell session for local tests."
Write-Host "Never run this configuration against Neon or another production database."
