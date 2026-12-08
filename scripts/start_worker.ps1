$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
if (-not (Test-Path ".venv\Scripts\python.exe")) { throw "Virtual environment missing. Run setup.ps1 first." }
& ".venv\Scripts\python.exe" "scripts\run_worker.py"
