# Database migrations

Alembic is the authoritative schema workflow. From an empty PostgreSQL 17
database, `alembic upgrade head` applies these revisions in order:

1. `20261216_00`: base `devices`, `raw_files`, and `readings` tables, keys,
   source constraints, and query indexes.
2. `20261208_01`: historical source support and uploaded-file provenance.
3. `20261216_02`: durable PostgreSQL ingestion outbox and transactional
   checkpoints.
4. `20261216_03`: shared login-attempt throttling state.
5. `20261216_04`: account and signed-client login rate limits.
6. `20261216_05`: database-backed users and sessions, organization/site ownership,
   tenant RLS, sensor parameter storage, replay-safe aggregates, and alert history.
7. `20261216_06`: worker heartbeat records and precise raw-file processing
   completion timestamps.
8. `20261217_01`: shared PostgreSQL nonce replay protection for signed internal
   API assertions.
9. `20261217_02`: synthetic sensor catalog metadata and alert rule controls.
10. `20261217_03`: persistent per-device alert evaluation scheduling and
    worker state.
11. `20261217_04`: explicit missing sensor-value quality and ordered
    validation-bound checks.

The base revision is additive for databases that already contain those three
tables. Existing databases recorded at `20261208_01` advance directly to
`20261216_02`; the earlier applied revision is not re-run. Review any
unversioned pre-existing schema before adopting Alembic, because the base
revision deliberately does not rewrite existing tables.

Create and initialize a disposable local database with:

```powershell
Set-Location C:\WaterMonitoring\backend
.\scripts\initialize_postgres_test.ps1
```

The script permits only the named local test databases, verifies that the
Docker service is PostgreSQL 17, creates the database if absent, runs Alembic,
and verifies the resulting revision. It never drops or truncates a database.
For automated bootstrap acceptance tests, set
`BOOTSTRAP_TEST_DATABASE_URL` to that local database URL and run:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest -q tests\test_database_bootstrap.py
```

For the full local integration suite, set `DATABASE_URL` to
`water_monitoring_test` and set both `BOOTSTRAP_TEST_DATABASE_URL` and
`API_CONTRACT_TEST_DATABASE_URL` to `water_monitoring_closure_test`.
`tests/conftest.py` refuses non-local or non-whitelisted database URLs before
test collection; tests do not read `.env` for database access and cannot fall
back to Neon.

Migrations create schema objects, not login roles or passwords. Provision a
separate read-only API role with `SELECT` on `devices`, `readings`, and
`uploaded_files`, plus only the `processing_status`/`received_at` columns from
`raw_files` and the `state`, `attempts`, `available_at`, `created_at`,
`lease_owner`, and `lease_until` columns from `ingestion_outbox` for protected
metrics. The Python API validates that these metrics grants are read-only.
The authentication role separately needs the user/session/audit operations
used by the dashboard auth API; avoid granting it unrelated sensor or ingestion
payload access. The ingestion role needs insert/select/update access limited
to the ingestion tables and columns validated by `scripts/run_worker.py`, plus
sequence usage. The dashboard login limiter requires a separate role with
`SELECT`, `INSERT`, `UPDATE`, and `DELETE` limited to
`public.auth_login_attempts` and `public.auth_login_rate_limits`; configure it
only through `AUTH_RATE_LIMIT_DATABASE_URL`. Trusted client identity is
optional and requires a separately managed `AUTH_TRUSTED_CLIENT_IP_SECRET`
shared only with an ingress that strips inbound identity headers and signs
the canonical client IP, timestamp, and HMAC. Requests without a valid trusted
signature still use the shared account limit. Use reviewed, environment-specific grants
after schema migration; do not grant schema creation, database creation,
unrelated table access, or superuser rights. The repository's
`scripts/runtime_roles.sql` is a production-specific example and must not be
used for local initialization.

Revision `20261216_05` intentionally leaves existing devices, readings, and
files unassigned. Non-Super-Admin roles cannot see those rows until ownership
is assigned through a separately approved data-mapping procedure. It adds
RLS policies using transaction-local `app.user_role`, `app.organization_id`,
and `app.site_id` settings; the dashboard must set these within each query
transaction. The Python worker and trusted service connections use dedicated
static database principals and never share tenant-scoped pooled connections.

The migration adds extensible parameter, aggregate, and alert tables. Aggregate
refresh is explicit through `public.refresh_reading_aggregates(grain, from, to)`;
late-arriving readings are included when their affected range is refreshed.
Total-volume fields store first/last observed values and are never summed.
Partitioning SQL under `migrations/isolated/phase2_partitioning.sql` remains
experimental; this forward migration does not rewrite or repartition existing
readings. `phase2_outbox.sql` and `phase5_ingestion_checkpoints.sql` are legacy
manual scripts; do not apply them after Alembic initialization.

Before any production migration, review the live schema, role grants, existing
experimental objects, every unassigned historical record, and the planned
organization/site mapping. Apply first to a disposable PostgreSQL 17 clone,
verify row counts and RLS using non-owner roles, confirm backup restoration, and
prepare forward recovery. Do not run these migrations against production
without that review and explicit authorization.

## Native partitioning status

Native time partitioning of `public.readings` is currently blocked for a safe
forward migration. `public.reading_parameter_values.reading_id` has a foreign
key to `public.readings(id)`, and PostgreSQL partitioned primary/unique
constraints must include the partition key. Partitioning also requires changing
the reading PK and dependent foreign-key design together. Existing historical
data, ingestion duplicate prevention and API contracts must not be weakened
for partitioning. Use a disposable database to prototype a new (id, recorded_at)
identity/foreign-key design before applying this to any real database.

No PostgreSQL extension is required by the runtime schema. PostgreSQL built-in
UUID, JSONB, identity/sequence, and timestamp types are used; message UUIDs are
generated in Python.
Revision `20261216_06` adds worker liveness and ingestion completion telemetry.
Runtime worker roles require `SELECT, INSERT, UPDATE` on
`public.ingestion_worker_heartbeats` and column-level `UPDATE` on
`raw_files.processed_at`; the read-only API role requires `SELECT` on heartbeat
state/timestamps and processed-file metrics. Apply `scripts/runtime_roles.sql`
only after reviewing its explicit role and database assumptions.

Revision `20261217_02` adds synthetic parameter catalog metadata and alert rule
controls. Revision `20261217_03` adds persistent evaluator schedule state and
additional event types. Revision `20261217_04` permits explicit `missing` parameter values and rejects
reversed validation bounds. These revisions do not enable real thresholds or
assign real sensor units.
Alert thresholds remain disabled until an operator explicitly approves them.

The continuous alert evaluator uses a dedicated `wm_python_alert_login` role,
provisioned from `scripts/alert_evaluator_role.sql` after the migration. It has
read access only to alert inputs and may write alert evaluation state, events,
and evaluator heartbeats; it has no ingestion queue access. Configure its
password out of band and use only `ALERT_DATABASE_URL` for the evaluator.
Database-backed heartbeats cannot detect an unavailable database; use an
independent service monitor for database and process outages.
