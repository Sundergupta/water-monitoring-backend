param(
    [ValidateSet("water_monitoring_test", "water_monitoring_closure_test")]
    [string]$DatabaseName = "water_monitoring_closure_test"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Invoke-External {
    param(
        [string]$Executable,
        [string[]]$Arguments
    )
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $output = & $Executable @Arguments 2>&1
        $exitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previousPreference
    }
    return [pscustomobject]@{
        Output = @($output)
        ExitCode = $exitCode
    }
}

$compose = Invoke-External "docker" @(
    "compose", "-f", "docker-compose.postgres-test.yml", "up", "-d", "--wait"
)
if ($compose.ExitCode -ne 0) {
    throw "Unable to start the isolated PostgreSQL 17 test container."
}
Write-Host ($compose.Output -join [Environment]::NewLine)

$containerResult = Invoke-External "docker" @(
    "compose", "-f", "docker-compose.postgres-test.yml", "ps", "-q", "postgres-test"
)
$containerId = ($containerResult.Output -join "").Trim()
if ($containerResult.ExitCode -ne 0 -or -not $containerId) {
    throw "Unable to identify the isolated PostgreSQL test container."
}

$identityResult = Invoke-External "docker" @(
    "exec", $containerId, "psql", "-X", "-U", "wm_test", "-d", "postgres", "-Atc",
    "SELECT current_user || '|' || current_setting('server_version_num')::integer;"
)
$identity = ($identityResult.Output -join "").Trim()
if ($identityResult.ExitCode -ne 0 -or $identity -notmatch '^wm_test\|17[0-9]{4,}$') {
    throw "Refusing initialization: expected the local PostgreSQL 17 test cluster."
}

$existingResult = Invoke-External "docker" @(
    "exec", $containerId, "psql", "-X", "-U", "wm_test", "-d", "postgres", "-Atc",
    "SELECT 1 FROM pg_database WHERE datname='$DatabaseName';"
)
$existing = ($existingResult.Output -join "").Trim()
if ($existingResult.ExitCode -ne 0) {
    throw "Unable to inspect the requested isolated test database."
}
if ($existing -ne "1") {
    $created = Invoke-External "docker" @(
        "exec", $containerId, "createdb", "-U", "wm_test", "-O", "wm_test", $DatabaseName
    )
    if ($created.ExitCode -ne 0) {
        throw "Unable to create the isolated test database."
    }
}

$env:DATABASE_URL = "postgresql+psycopg://wm_test:wm_test_only_change_me@127.0.0.1:55432/${DatabaseName}?sslmode=disable"
$migration = Invoke-External ".\.venv\Scripts\python.exe" @("-m", "alembic", "upgrade", "head")
if ($migration.ExitCode -ne 0) {
    Write-Host ($migration.Output -join [Environment]::NewLine)
    throw "Alembic database initialization failed."
}

$verificationResult = Invoke-External "docker" @(
    "exec", $containerId, "psql", "-X", "-U", "wm_test", "-d", $DatabaseName, "-Atc",
    "SELECT current_database() || '|' || current_setting('server_version_num')::integer || '|' || (SELECT version_num FROM public.alembic_version);"
)
$verification = ($verificationResult.Output -join "").Trim()
if ($verificationResult.ExitCode -ne 0 -or $verification -notmatch "^$DatabaseName\|17[0-9]{4,}\|20261216_06$") {
    throw "Post-migration identity or Alembic revision verification failed."
}

Write-Host "Initialized isolated PostgreSQL 17 database '$DatabaseName' at Alembic revision 20261216_06."
Write-Host "No production database was accessed."
