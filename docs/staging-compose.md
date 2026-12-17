# Local container staging template

This is configuration only. It has not been deployed and must not be pointed
at production databases, users, devices, or CSV archives.

## What it runs

The Compose template runs the Next.js dashboard, FastAPI service, ingestion
worker, alert evaluator, and an HTTPS Nginx proxy as separate restartable
services. A private Node trusted-ingress sidecar signs the address supplied by
Nginx; only Nginx publishes a port. The API, workers, signer, and dashboard
communicate over separate Compose networks. The Python and Node application
images run as non-root users; the ingestion worker stores its TEST-mode files
and raw archive in the host directory configured by
`INGESTION_STATE_HOST_PATH`. PostgreSQL remains external and must be reachable
only through the service security group and TLS.

The initial AWS sizing proposal is one burstable EC2 instance with 2 vCPUs and
4 GiB RAM (for example, a regional `t3.medium`) and a small, single-AZ
PostgreSQL staging instance in private subnets. This is a cost-oriented
synthetic staging baseline, not a production availability recommendation.
Estimate actual regional compute, database, storage, backup, transfer, and log
costs before provisioning.

## Preparing the template

1. Build an isolated synthetic PostgreSQL database from reviewed Alembic
   migrations. Do not copy production data.
2. Create the staging migration login and empty database, run Alembic as that
   database owner, then provision the separate dashboard data, authentication,
   rate-limit, read-only API, ingestion, alert evaluator, and replay logins.
   The provided `create_staging_migration_role.sql` and
   `provision_staging_runtime_roles.sql` scripts are for a dedicated staging
   database only. The monitoring and backup scripts create separate restricted
   read-only identities; both require `BYPASSRLS` for their specific global
   operational purpose and must never be used by app containers. All database
   URLs must use TLS certificate verification.
3. Generate independent random values for `SESSION_SECRET`,
   `PYTHON_SERVICE_TOKEN`, and `PYTHON_SCOPE_SECRET`. The Python scope secret
   must not be sent to a browser. Keep each database role credential scoped to
   its corresponding service URL.
4. Copy `staging.env.example` to an access-controlled runtime environment file
   outside source control, replace every placeholder, and set the TLS
   certificate/key and PostgreSQL CA certificate paths to trusted files.
   Generate `SESSION_SECRET`, `PYTHON_SERVICE_TOKEN`,
   `PYTHON_SCOPE_SECRET`, and `AUTH_TRUSTED_CLIENT_IP_SECRET` independently.
   The trusted-client secret is shared only by the dashboard and private
   signer. For AWS, inject secrets from Secrets Manager or SSM at runtime; do
   not bake them into images, user data, or container layers.
5. Set `AUTHORIZED_TEST_FILENAME` to the exact synthetic CSV fixture name.
   The reader blocks every other filename and verifies the name again when
   replaying queued files. Do not broaden this allow-list for real devices.
6. Validate without starting services:

   ```powershell
   docker compose --env-file staging.env -f docker-compose.staging.example.yml config
   ```

   Build and run only after confirming every database URL names the isolated
   synthetic staging database and the TLS files are synthetic/staging
   certificates. No deployment or cloud resource provisioning is included.

The dashboard build no longer requires a database URL at build time. Database
connections are opened only when the corresponding runtime request needs
them. The container excludes local environment files and uses Next.js
standalone output.

## Health, logs, restart, and recovery

- API readiness checks schema and database access at `/health/ready`; liveness
  and readiness should be monitored separately.
- Dashboard health checks the local session endpoint. Nginx validates its
  configuration, and the trusted ingress has a local liveness check. Nginx is
  the only service with a published port; neither the Python API nor PostgreSQL
  has a host-published port.
- Compose uses `restart: unless-stopped` and has bounded shutdown grace periods.
  Docker restart policies restart exited containers, not containers merely
  marked unhealthy. Configure a host/CloudWatch alarm for unhealthy status and
  an operator or SSM automation to restart a confirmed failed service.
- Compose applies bounded `json-file` log rotation. Install the CloudWatch
  agent on EC2 to ship container and worker logs with finite log-group
  retention.
- `provision_staging_monitoring_role.sql` and
  `publish_staging_metrics.sh` provide a host-side, one-minute CloudWatch
  publisher for database availability, queue age/depth, failed ingestion,
  worker heartbeats, and latest-reading age. It can publish database failure
  independently of the application process. Keep its credentials in a
  root-readable secret file and its IAM permissions limited to metric writes.
- The protected Python metrics endpoint exposes ingestion queue depth/age and
  ingestion-worker heartbeat. It does not expose alert-evaluator heartbeat;
  monitor the alert service process independently and query its heartbeat with
  a separately restricted monitoring identity if database-backed liveness is
  required. Do not publish global queue state as an industry-owned alert.
- Container output is available to the host/container runtime. Before AWS use,
  configure bounded CloudWatch retention, structured log collection, metric
  alarms, disk alarms, and credential/payload redaction.
- `INGESTION_STATE_HOST_PATH` is a host-local bind mount, not an off-host
  backup. It contains original archived CSVs and worker state.
  `staging_backup.sh` plus the systemd timer configuration can copy a
  PostgreSQL custom-format dump and raw archives to private, versioned,
  SSE-KMS-protected S3. The script verifies the PostgreSQL dump checksum after
  upload and records SHA-256 manifests for restoration.
- PostgreSQL backup/PITR, raw-file recovery, role/password recovery, TLS
  certificate rotation, and restore drills are separate operational
  procedures. A Compose rollback does not roll back an already-applied
  database migration.

The Nginx template overwrites forwarding and ingress-IP headers from
`$remote_addr` and clears public service/scope claims. Only the edge network
connects Nginx to the signer; that sidecar strips `X-WM-*` and service-token
claims, signs the single forwarded IP, and forwards to the private dashboard.
The dashboard validates the HMAC and timestamp before using a client rate
limit. Do not attach other services to the edge network or expose the signer.
If an ALB or another proxy is added, configure a restricted trusted-proxy
chain before using `$remote_addr`; never append or trust arbitrary
`X-Forwarded-For`.

## Rollback

For an application-only rollback, stop the Compose stack and start the
previously validated immutable image tags with the same reviewed runtime
configuration. Preserve the PostgreSQL database and `ingestion-state` volume;
do not remove volumes. Schema downgrade is not part of this procedure. Restore
the database from a verified backup only when a separate recovery decision
requires it, then verify the exact migration head, role grants, tenant RLS,
queue/checkpoints, and raw-file archive before resuming workers.

## Not included

This template does not provision AWS IAM, EC2, RDS, S3, CloudWatch, DNS, or
certificates. Backups and metrics run only after the documented host services
and IAM role are installed. The
future scalable target remains separate ECS services behind an ALB/WAF, private
Multi-AZ PostgreSQL, encrypted/versioned object storage, Secrets Manager, and
independently monitored workers as described in
[aws-staging-architecture.md](./aws-staging-architecture.md).
