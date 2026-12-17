# Water Monitoring Python Backend

The Python API and ingestion worker are additive to the existing Next.js and
FileZilla setup. The current Vercel routes remain the production API until a
secured, reachable Python host is configured there.

## Local configuration

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\setup.ps1
```

`.env` is local-only. Keep the existing `DATABASE_URL` unchanged. The worker
requires a separate restricted `WORKER_DATABASE_URL`, and FastAPI requires a
read-only `API_DATABASE_URL`; neither service falls back to the existing URL.
All PostgreSQL URLs use `sslmode=verify-full` and the Certifi CA bundle. Do not
copy credentials into source control. The worker does not process files unless
`AUTHORIZED_TEST_FILENAME` matches one exact incoming filename. Historical
import is not enabled.

The continuous alert evaluator uses a separate restricted `ALERT_DATABASE_URL`;
provision its read-only sensor/rule access and alert-state writes with
`scripts\alert_evaluator_role.sql`. Do not reuse the API, ingestion, replay, or
login-rate-limit database credential for this worker. Keep evaluation rules
disabled until their units, bounds, and operational owners are explicitly
approved. Its database heartbeat is useful for service health, but cannot
report a database outage while the database itself is unreachable; configure
an independent host/service monitor for that failure mode.

## Start and stop

Start the API in a PowerShell window:

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\start_api.ps1
```

Start the worker in a separate PowerShell window:

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\start_worker.ps1
```

The worker holds an OS-level lock for its whole lifetime. A second independent
worker exits without scanning. The Windows Python launcher may show a parent
and child process; use the lock check, not PID count, to check for a second
logical worker.

Run the alert evaluator as a separate continuously supervised process only
after `ALERT_DATABASE_URL` and its restricted role are configured:

```powershell
Set-Location C:\WaterMonitoring\backend
.\.venv\Scripts\python.exe .\scripts\run_alert_evaluator.py --interval-seconds 5
```

Give it an independent service/task identity and restart policy. Do not rely on
the database heartbeat as the sole monitor for a process or database outage.

Stop gracefully from another PowerShell window:

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\stop_worker.ps1
```

The stop script writes a shutdown marker and waits; it never deletes an active
lock. Restart with `.\scripts\start_worker.ps1`. View logs with:

```powershell
Get-Content C:\WaterMonitoring\logs\python-reader.log -Wait
```

Health:

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

Business API endpoints require the private `SERVICE_TOKEN` in
`X-Service-Token` and a short-lived Super Admin scope signature. Provision a
separate `PYTHON_SCOPE_SECRET` (minimum 32 characters) only in the dashboard
server and Python API environments; do not use the service token as the HMAC
key. Calls with a valid service token but no valid signed scope are rejected.
The signed assertion is issued only after the dashboard validates a
database-backed or controlled legacy Super Admin session. Leave
`PYTHON_API_BASE_URL` unset in the dashboard's Vercel environment until the
Python service has a secure, reachable endpoint. Swagger,
ReDoc, and the OpenAPI schema are disabled.

## Render API deployment

The root `render.yaml` describes a native Python web service. It installs
`requirements.txt`, runs `app.main:app` on Render's `$PORT` using the Free
512 MB web-service plan, and checks `/health/live`. Render supplies `PORT`
(default `10000`). The Docker image also binds to `0.0.0.0` and uses `10000`
when `PORT` is unset; the local PowerShell API launcher remains on
`127.0.0.1:8000`. `/health/ready` separately
verifies database connectivity and the read-only role. `.python-version`
selects Python 3.13. The API does not require
the ingestion worker, `WORKER_DATABASE_URL`, `DATABASE_URL`, Windows paths, or
local files to start. Business requests fail closed unless `API_DATABASE_URL`
and `SERVICE_TOKEN` are configured.

Set these Render environment variables in the service dashboard:

- `API_DATABASE_URL`: PostgreSQL URL for a dedicated read-only role with
  `SELECT` access to `public.devices` and `public.readings`; TLS is enforced
  using `sslmode=verify-full` and Certifi.
- `SERVICE_TOKEN`: high-entropy private token sent by trusted API clients in
  `X-Service-Token`; never put it in this repository or frontend source.
- `PYTHON_SCOPE_SECRET`: independent random HMAC key, at least 32 characters,
  shared only with the dashboard server that signs short-lived Super Admin
  assertions. It is not a user credential and must never be exposed to browsers.
- `ASSERTION_REPLAY_DATABASE_URL`: PostgreSQL URL for the dedicated internal
  assertion replay table. It must point to the same database and migration state
  as the API and use the restricted `wm_python_replay_login` credential.
  Provision its group and login roles with `scripts/assertion_replay_role.sql`,
  then set the login password out of band. Requests fail closed when replay
  verification is unavailable. The replay table has a 100,000-record hard
  capacity and removes expired rows in bounded batches; capacity exhaustion
  fails closed until cleanup has freed storage.

`PORT` is supplied by Render. Do not set `DATABASE_URL` or
`WORKER_DATABASE_URL` for the API service. Keep the existing Vercel routes
active until the hosted API and its caller-side secret configuration are
independently verified.

## Automatic Windows startup

The task registration script is idempotent and uses the existing virtualenv,
working directory, persistent log, one-instance lock and limited run level.
It refuses to register unless `WORKER_DATABASE_URL` is configured.
Registering an AtStartup task requires an authorized administrator. Run this
command manually from a normal PowerShell window; UAC will request elevation,
then the script prompts for the Windows account password for Task Scheduler:

```powershell
Start-Process powershell.exe -Verb RunAs -ArgumentList '-NoProfile -ExecutionPolicy Bypass -File "C:\WaterMonitoring\backend\scripts\register_worker_task.ps1"'
```

Inspect or stop the task:

```powershell
Get-ScheduledTask -TaskName WaterMonitoringPythonReader
Set-Location C:\WaterMonitoring\backend
.\scripts\stop_worker.ps1
```

Remove the task from elevated PowerShell:

```powershell
& 'C:\WaterMonitoring\backend\scripts\register_worker_task.ps1' -Unregister
```

## Tests and database initialization

```powershell
Set-Location C:\WaterMonitoring\backend
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\scripts\initialize_postgres_test.ps1 -DatabaseName water_monitoring_test
$env:DATABASE_URL = "postgresql+psycopg://wm_test:wm_test_only_change_me@127.0.0.1:55432/water_monitoring_test?sslmode=disable"
.\.venv\Scripts\python.exe -m pytest -q
```

The production image and Render service install only `requirements.txt`;
test-only tools are listed in `requirements-dev.txt`.

The database bootstrap test can also run against a dedicated native PostgreSQL
17 test cluster without Docker. Set `DATABASE_URL` to
`water_monitoring_test` and `BOOTSTRAP_TEST_DATABASE_URL` to
`water_monitoring_closure_test`; both must use `wm_test` on
`127.0.0.1:55432`. The test creates uniquely named empty, bootstrap, and restore
databases, applies Alembic migrations to the generated databases, then uses
`pg_dump`, `pg_restore`, and `psql` to verify a synthetic backup and restore.
Only generated databases are dropped. Set `BACKUP_RESTORE_EVIDENCE_DIR` to a
local evidence directory to retain the custom-format backup and sanitized
verification summary. The backup test covers database state, not the raw-file
archive, application configuration, secrets, or cloud infrastructure.

Alembic is the authoritative database schema workflow. A fresh PostgreSQL 17
database is initialized in revision order by
`.\scripts\initialize_postgres_test.ps1`; see `migrations\README.md` for the
tables, compatibility behavior, runtime role prerequisites, and experimental
SQL files that are intentionally outside the migration chain. Never point
these local commands at Neon or another production database.

Distributed PostgreSQL ingestion checkpoints are persisted in
`public.ingestion_checkpoints` in the same transaction as each committed
Checkpoint invariant: `last_committed_row` is the greatest contiguous input
row position verified against durable reading values during the current replay.
Every replay first resets that position to zero, then advances it in the same
transaction as each chunk's reading merge. It is progress evidence only and is
never used to skip source rows. `inserted_readings` is the current durable
count attributed to that raw-file ID, not a row-position proxy. A PostgreSQL
queue lease is locked and checked before chunk work and checked again before
commit, fencing stale workers from updating checkpoints or readings. If
readings are deleted independently, the next replay resets the checkpoint and
reconstructs from the preserved archived source.

Older local JSON checkpoint files are left untouched and are not consulted by
the PostgreSQL worker. The Alembic durability revision creates both the
PostgreSQL queue and checkpoint tables; do not apply the legacy manual scripts
under `migrations\isolated` after initialization.

The actual-worker benchmark is guarded to accept only the local Docker test
database (`water_monitoring_test` on `127.0.0.1:55432`, role `wm_test`) and
requires the 30-second statement timeout. Example:

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\setup_postgres_test.ps1
.\.venv\Scripts\python.exe .\scripts\benchmark_actual_workers.py `
  --workers 1,2,4 --repetitions 3 --rows 100000 --files 100 `
  --chunk-size 5000
```

The benchmark verifies reading identities and values, raw-file statuses,
checkpoints and queue acknowledgements through an independent connection.
It writes structured results under `backend\data`; a resource preflight and
256 MiB runtime RAM floor stop runs that exceed local headroom. It is synthetic
test data only and does not enable live ingestion.

`scripts/runtime_roles.sql` documents the restricted worker-role grants. The
`wm_python_ingest` role was provisioned for local ingestion; it is not the API
role. Configure `API_DATABASE_URL` with a separate read-only credential, such
as the existing `dashboard_reader`, without changing the Vercel connection.

The worker and API refuse to start using `DATABASE_URL` as a runtime fallback.
The worker verifies its effective role grants at startup; the API verifies its
read-only role on requests. The task registration script performs the same
worker-role check before creating a scheduled task.

The pending FileZilla test fixture is
`test_python_filezilla_20261208_1442.csv` in this directory. It is not in the
incoming folder. Keep `AUTHORIZED_TEST_FILENAME` set to that exact filename;
do not upload it until the restricted worker role is configured and the worker
has been started successfully.

Ashadeep rows preserve the source row, timestamp text, blanks, exact numeric
strings and additional columns. The file names identify a BW label only;
IMEIs, device IDs, units, status codes and `Total` semantics are not considered
verified. Such data stays out of `readings` until each mapping and measurement
meaning is explicitly approved. No historical bulk import is performed.

## Rollback

Stop Python first and verify no worker holds the lock:

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\stop_worker.ps1
```

Then start the unchanged previous reader (do not run both readers):

```powershell
node C:\WaterMonitoring\csv-reader\csv-reader.cjs
```
