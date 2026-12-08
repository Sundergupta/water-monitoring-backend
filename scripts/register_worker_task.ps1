param(
    [switch]$Unregister
)

$requiresAdmin = [Security.Principal.WindowsPrincipal]::new(
    [Security.Principal.WindowsIdentity]::GetCurrent()
).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $requiresAdmin) {
    throw "Run this script from an elevated PowerShell window using the command in backend/README.md."
}

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$taskName = "WaterMonitoringPythonReader"
$python = Join-Path $root ".venv\Scripts\python.exe"
$worker = Join-Path $root "scripts\run_worker.py"
$environment = Join-Path $root ".env"

if ($Unregister) {
    Unregister-ScheduledTask -TaskName $taskName -Confirm:$false -ErrorAction SilentlyContinue
    exit 0
}

if (-not (Test-Path $python)) { throw "Python environment is missing: $python" }
if (-not (Test-Path $environment)) { throw "Create and securely configure $environment first." }
$workerRoleCheck = & $python -c "from app.config import Settings; from app.database import create_database_engine; from scripts.run_worker import validate_worker_role; s=Settings(); assert s.worker_database_url, 'WORKER_DATABASE_URL is not configured'; e=create_database_engine(s.worker_database_url); validate_worker_role(e); e.dispose(); print('verified')"
if ($LASTEXITCODE -ne 0 -or $workerRoleCheck -ne "verified") {
    throw "A verified restricted WORKER_DATABASE_URL is required before registering automatic startup."
}

$currentIdentity = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$credential = Get-Credential -UserName $currentIdentity -Message "Credentials are used only by Task Scheduler for the limited-user startup task."
$password = $credential.GetNetworkCredential().Password
$action = New-ScheduledTaskAction -Execute $python -Argument "`"$worker`"" -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -AtStartup
$settings = New-ScheduledTaskSettingsSet `
    -MultipleInstances IgnoreNew `
    -RestartCount 5 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -StartWhenAvailable `
    -ExecutionTimeLimit ([TimeSpan]::Zero)

try {
    Register-ScheduledTask `
        -TaskName $taskName `
        -Action $action `
        -Trigger $trigger `
        -Settings $settings `
        -User $credential.UserName `
        -Password $password `
        -RunLevel Limited `
        -Force | Out-Null
    & icacls.exe $environment /inheritance:r /grant:r ($credential.UserName + ":(R)") | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Could not restrict environment file permissions." }
}
finally {
    $password = $null
    $credential = $null
}
Write-Output "Registered $taskName for automatic startup as a limited user."
