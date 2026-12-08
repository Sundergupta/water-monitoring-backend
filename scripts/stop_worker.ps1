$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$marker = Join-Path $root ".worker.shutdown"
$workerScriptName = "run_worker.py"
[System.IO.File]::WriteAllText($marker, "stop")
$deadline = (Get-Date).AddSeconds(90)
do {
    $worker = Get-CimInstance Win32_Process |
        Where-Object {
            $_.Name -match '^python(w)?\.exe$' -and
            $_.CommandLine -match [regex]::Escape($workerScriptName)
        }
    if (-not $worker) { break }
    Start-Sleep -Seconds 1
} while ((Get-Date) -lt $deadline)
if ($worker) { throw "Worker did not stop gracefully within 90 seconds; marker remains for retry." }
Write-Output "Python worker stopped gracefully."
