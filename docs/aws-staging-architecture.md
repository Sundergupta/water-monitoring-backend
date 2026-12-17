# AWS staging architecture proposal

This is a deployment design only. It does not create resources, change DNS,
alter credentials, or migrate the database.

## Initial low-cost staging

- One small Linux EC2 instance in a dedicated VPC runs the Next.js dashboard,
  FastAPI service, ingestion worker, and alert evaluator as separate
  containers/systemd units. Keep the two workers independently restartable and
  retain the existing worker lock and queue lease protections.
- Give the alert evaluator its own restricted database login and
  `ALERT_DATABASE_URL`, separate from the read-only API, ingestion, and replay
  roles. Run it as a supervised service with bounded restart backoff, resource
  limits, JSON logs, and a health alarm based on its heartbeat age.
- Caddy or Nginx terminates HTTPS on the instance using an ACM-backed load
  balancer only if the added cost is acceptable. Expose only TCP 443 publicly;
  use Systems Manager Session Manager instead of public SSH. The proxy strips
  inbound `X-WM-*` scope and client-IP headers before setting trusted values.
- Use a small private-subnet RDS for PostgreSQL, Single-AZ for non-production
  staging only. Permit inbound 5432 only from the application security group.
  Existing Neon PostgreSQL can remain in use if its network policy allows
  encrypted connections from the application and its availability is accepted.
- Use SQS Standard for durable queueing and a private S3 bucket for immutable
  original CSV archives. Enable bucket versioning, server-side encryption,
  public-access blocking, lifecycle transition policies, and narrowly scoped
  IAM roles. Retain the application's transactional PostgreSQL outbox/checkpoint
  behavior; do not treat queue acknowledgement as an ingestion commit.
- Store database URLs, service tokens, HMAC keys, and signing keys in Secrets
  Manager or SSM Parameter Store SecureString. Inject them at runtime; never
  bake them into images or user data.
- Send structured application, worker, and proxy logs to CloudWatch Logs.
  Publish protected health/queue/latency metrics, alarms for worker heartbeat,
  dead letters, failed ingestion, database readiness, and disk usage. Set
  explicit log retention and redact credentials and reading payloads.
- Monitor the alert evaluator process and PostgreSQL connectivity independently
  of its database heartbeat; the evaluator cannot persist an outage signal to
  the database that is unavailable. Send no external alert notifications from
  staging until routing and ownership are explicitly approved.
- Enable automated database backups and point-in-time recovery where supported.
  Version and replicate raw archives separately. Test restore into a different
  database before a release.

This single-instance option is suitable only for synthetic staging and
controlled operator testing. It is not highly available; loss of that host
stops the UI, API, and workers until recovery.

## Future scalable production

- Place the dashboard and API in separate ECS Fargate services behind an
  internet-facing Application Load Balancer with ACM TLS, AWS WAF, health
  checks, and rate limits. Keep API task ports private.
- Run ingestion and alert evaluation as separate ECS services with independent
  scaling and IAM task roles. Use SQS visibility timeouts, redrive/DLQs,
  idempotent handlers, and PostgreSQL transactional outbox/checkpoint
  reconciliation.
- Use Multi-AZ RDS PostgreSQL (or evaluate Aurora PostgreSQL only after
  compatibility and cost testing). Keep it in isolated private subnets, require
  TLS, use connection pooling such as RDS Proxy when measured connection
  pressure warrants it, and enforce least-privilege runtime roles and database
  RLS.
- Keep original CSVs in a private, versioned S3 bucket with SSE-KMS, object
  access logging, scoped task roles, lifecycle rules approved for retention,
  and a separately tested restore path.
- Use private subnets for tasks and data, VPC endpoints for S3, SQS, ECR,
  CloudWatch, and Secrets Manager where practical, and NAT only for required
  egress. Restrict ingress/egress by security group and service identity.
- Use deployment circuit breakers, immutable image digests, health-gated
  rollouts, and a documented previous task-definition/image rollback. Database
  changes remain forward-only unless the migration explicitly proves a safe
  downgrade on a disposable clone.
- Centralize logs, metrics, traces, and audit events in CloudWatch. Alert on
  queue age/depth, retry and DLQ growth, worker heartbeat, stale devices,
  ingestion failures, API 5xx/latency, database storage/connections, backup
  failures, and certificate expiry. Keep operational endpoints private.

## Existing technology compatibility

Keep Next.js, FastAPI, PostgreSQL, and the current durable ingestion model.
Neon remains a valid PostgreSQL option if TLS certificate verification, network
allowlisting, connection capacity, backups, RLS behavior, and latency are
verified for the chosen AWS topology. Do not copy production data into staging;
use synthetic fixtures or an explicitly approved anonymized clone.

## Release gates and cost controls

Before provisioning, estimate regional EC2/ECS, RDS storage/backup, ALB/WAF,
NAT, S3, SQS, CloudWatch retention, data transfer, and KMS costs. Establish
budgets and billing alarms. Choose a staging region and data-residency policy.
Provisioning, IAM trust policies, DNS, certificates, and account access require
separate review and authorization.

Pre-staging gates include: a verified restore, synthetic cross-industry tests,
database migration rehearsal, runtime-role checks, secret rotation procedures,
worker restart/replay tests, alert recovery tests, TLS and firewall review,
resource limits, and rollback rehearsal. No live device, actual organization,
or regulatory threshold should be enabled by this proposal.

## Partitioning status

The existing experimental SQL is not production-ready. The current readings
table has a globally unique `id` primary key, a foreign key from
`reading_parameter_values.reading_id`, a raw-file foreign key, and a duplicate
constraint on `(device_id, recorded_at, source_type)`. PostgreSQL range
partitioning by `recorded_at` cannot preserve global `UNIQUE(id)` or the
existing `reading_id` foreign key without a global identity registry and
composite time-aware references. The safe next step is a separate forward
migration prototype on an empty clone, followed by a copy/compare/rollback
rehearsal against synthetic data. Do not apply the current experimental
`readings_v2` SQL or replace the live readings table as part of staging setup.
