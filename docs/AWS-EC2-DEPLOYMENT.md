# Isolated AWS EC2 Synthetic Staging Deployment

This guide deploys the existing Next.js dashboard, Python FastAPI API,
continuous ingestion worker, alert evaluator and Nginx HTTPS proxy for
**synthetic staging data only**. It does not deploy AWS production resources,
access production Neon, activate physical devices, copy real CSV or historical
data, or provide industrial sensor thresholds.

The current local Docker Desktop Linux engine is unavailable, so this guide
has not been executed on a Linux host. Execute it only after AWS account
approval and staging infrastructure are available.

## Deployment stages

- **Stage A:** AWS account, budget and EC2.
- **Stage B:** Ubuntu, SSH or SSM, Docker and PostgreSQL 17 clients.
- **Stage C:** isolated PostgreSQL/RDS and migrations.
- **Stage D:** least-privilege roles and application containers.
- **Stage E:** private login and synthetic CSV ingestion.
- **Stage F:** backups, CloudWatch, alarms and shutdown.

Commands are labeled **AWS Console**, **Windows PowerShell**, **Ubuntu
terminal**, or **PostgreSQL psql** so they are not run in the wrong place.

# Stage A: AWS account, budget and EC2

## A1. Create and secure the AWS account context

In the **AWS Console**:

1. Select **Asia Pacific (Mumbai), `ap-south-1`**.
2. Enable MFA for the account/operations administrator.
3. Create a billing budget and alert, such as when forecasted cost exceeds the
   account owner's approved staging limit.
4. Use an isolated staging VPC, subnet and PostgreSQL security group.
5. Use one EC2 instance profile for:
   - Systems Manager
   - CloudWatch metrics and logs
   - The staging S3 backup bucket
   - The staging KMS key

Do not use long-lived AWS access keys on the EC2 instance.

## A2. Launch the EC2 host

Select:

- **Ubuntu Server 24.04 LTS**
- **64-bit x86/AMD64**
- `t3.medium`: 2 vCPUs and 4 GiB RAM
- 40 GiB encrypted gp3 root storage
- A private or public subnet according to the approved network design

This instance is only a recommended starting point. Increase resources if
Docker build or runtime measurements show sustained pressure.

Create or attach a staging security group with only these rules:

| Direction | Protocol/port | Source or destination |
|---|---|---|
| Inbound | TCP 443 | Approved staging tester IP ranges |
| Inbound | TCP 22 | Temporary administrator `/32`, or omit if SSM is used |
| Inbound, temporary | TCP 80 | Tester IP range or `0.0.0.0/0` only during HTTP certificate issuance |
| Outbound | TCP 53 | DNS resolvers |
| Outbound | TCP 80 and 443 | Package repositories, Docker Hub, AWS APIs and certificate validation |
| Outbound | TCP 5432 | The RDS/PostgreSQL staging security group |
| Database inbound | TCP 5432 | The EC2 staging security group |

Do not publish ports 3000, 3100 or 10000 on the EC2 host. Never expose PostgreSQL
to `0.0.0.0/0`.

An Elastic IP is optional. Public IPv4 is separately billed and may incur cost
even while the instance is stopped.

## A3. Estimated cost considerations

- EC2: instance-hours, stopped instances still incur attached storage cost.
- RDS: instance size, storage, automated backups and data transfer.
- EBS: gp3 allocation and snapshot retention.
- S3: object storage, requests, KMS requests and versioning.
- CloudWatch: logs, metrics, alarms, agent traffic and retention.
- KMS: customer-managed key and cryptographic requests.
- Public IPv4: charged while allocated, including Elastic IP allocation.

Set account-owner-approved limits and alarms. This repository cannot determine
an appropriate budget amount.

# Stage B: Ubuntu connection and Docker installation

## B1. Connect

Preferred: **AWS Console -> EC2 -> Connect -> Session Manager**.

Temporary SSH from **Windows PowerShell**:

```powershell
$Key = "C:\Users\<you>\.ssh\water-monitoring-staging.pem"
ssh -i $Key ubuntu@<EC2_PUBLIC_IP>
```

SSH host-key and key-file permissions must be verified. Remove temporary SSH
access after deployment when SSM is preferred.

## B2. Transfer only approved source files

Do not transfer `.env`, `.env.*`, private keys, local databases, `node_modules`,
`.next`, virtual environments, logs, snapshot directories, original CSV files,
Git directories or backup archives.

Use an allowlisted copy from **Windows PowerShell**:

```powershell
$Source = "C:\WaterMonitoring"
$Stage = Join-Path $env:TEMP (
    "water-monitoring-staging-" +
    [guid]::NewGuid().ToString("N")
)
$Zip = Join-Path $env:TEMP "water-monitoring-staging-transfer.zip"

New-Item -ItemType Directory -Force -Path `
    "$Stage\backend" `
    "$Stage\dashboard" `
    "$Stage\dashboard\public" |
    Out-Null

robocopy "$Source\backend\app" "$Stage\backend\app" /E |
    Out-Null
robocopy "$Source\backend\migrations" "$Stage\backend\migrations" /E |
    Out-Null
robocopy "$Source\backend\scripts" "$Stage\backend\scripts" /E |
    Out-Null
robocopy "$Source\backend\deploy\aws" "$Stage\backend\deploy\aws" /E |
    Out-Null
robocopy "$Source\backend\docs" "$Stage\backend\docs" /E |
    Out-Null
robocopy "$Source\dashboard\src" "$Stage\dashboard\src" /E |
    Out-Null
robocopy "$Source\dashboard\public" "$Stage\dashboard\public" /E |
    Out-Null

$backendFiles = @(
    "Dockerfile",
    ".dockerignore",
    "alembic.ini",
    "requirements.txt",
    "docker-compose.staging.example.yml",
    "nginx-staging.conf",
    "staging.env.example"
)
foreach ($file in $backendFiles) {
    Copy-Item -LiteralPath "$Source\backend\$file" `
        -Destination "$Stage\backend\$file"
}

$dashboardFiles = @(
    "Dockerfile",
    ".dockerignore",
    "package.json",
    "package-lock.json",
    "eslint.config.mjs",
    "next.config.ts",
    "tsconfig.json",
    "next-env.d.ts",
    "trusted-ingress.mjs"
)
foreach ($file in $dashboardFiles) {
    Copy-Item -LiteralPath "$Source\dashboard\$file" `
        -Destination "$Stage\dashboard\$file"
}

Copy-Item `
    "$Source\backend\deploy\aws\synthetic_staging.csv" `
    "$Stage\synthetic_staging.csv"

Compress-Archive -Path "$Stage\*" -DestinationPath $Zip -Force
scp -i $Key $Zip `
    ubuntu@<EC2_PUBLIC_IP>:/tmp/water-monitoring-staging.zip

scp -i $Key `
    "$Source\backend\deploy\aws\synthetic_staging.csv" `
    ubuntu@<EC2_PUBLIC_IP>:/tmp/synthetic_staging.csv
```

The transfer includes the approved synthetic fixture separately. If it is not
needed outside the staging folder, copy it from the archive's
`synthetic_staging.csv` instead of sending it twice.

Unpack in an **Ubuntu terminal**:

```bash
sudo apt-get update
sudo apt-get install -y unzip

sudo install -d -m 0750 /opt/water-monitoring
sudo unzip -q \
  /tmp/water-monitoring-staging.zip \
  -d /opt/water-monitoring

sudo chown -R root:root /opt/water-monitoring
sudo chmod -R go-w /opt/water-monitoring

cd /opt/water-monitoring/backend
```

Delete the archive after confirming the extracted allowlisted files.

## B3. Install Docker Engine and Compose

In an **Ubuntu terminal**:

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings

sudo curl -fsSL \
  https://download.docker.com/linux/ubuntu/gpg \
  -o /etc/apt/keyrings/docker.asc

sudo chmod a+r /etc/apt/keyrings/docker.asc

echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo \"${UBUNTU_CODENAME:-$VERSION_CODENAME}\") stable" |
  sudo tee /etc/apt/sources.list.d/docker.list >/dev/null

sudo apt-get update
sudo apt-get install -y \
  docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin

sudo systemctl enable --now docker
sudo docker version
sudo docker compose version
```

Use `sudo docker`. Adding a normal account to the `docker` group grants
root-equivalent access.

## B4. Install PostgreSQL 17 and AWS CLI

The local `pg_dump` and `pg_restore` major version should match PostgreSQL 17.
Install the official PostgreSQL packages before the first `psql` command:

```bash
sudo apt-get install -y curl ca-certificates gnupg lsb-release

sudo install -d -m 0755 /usr/share/postgresql-common/pgdg

curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc |
  sudo gpg --dearmor -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.gpg

echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.gpg] https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" |
  sudo tee /etc/apt/sources.list.d/pgdg.list >/dev/null

sudo apt-get update
sudo apt-get install -y postgresql-client-17

psql --version
pg_dump --version
pg_restore --version
```

Install AWS CLI v2:

```bash
curl -fsSL \
  "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" \
  -o /tmp/awscliv2.zip

sudo apt-get install -y unzip
unzip -q /tmp/awscliv2.zip -d /tmp
sudo /tmp/aws/install
aws --version
```

## B5. Install and protect the RDS CA certificate

Obtain the matching AWS RDS CA bundle for the RDS region and PostgreSQL endpoint
before creating any database connection:

```bash
sudo install -d -m 0700 /etc/water-monitoring
sudo install -m 0644 \
  <RDS_CA_FILE> \
  /etc/water-monitoring/postgresql-ca.pem

export PGSSLMODE=verify-full
export PGSSLROOTCERT=/etc/water-monitoring/postgresql-ca.pem
```

Verify with a permitted RDS endpoint before proceeding.

# Stage C: isolated PostgreSQL, migrations and roles

## C1. Create the RDS database

Create a private PostgreSQL 17 RDS instance or provisioned PostgreSQL database
that:

- Is encrypted
- Uses automated backups
- Uses a staging-only security group
- Permits only the EC2 staging security group on TCP 5432
- Uses the RDS CA certificate
- Has no public accessibility

Do not use the existing Neon production database or copy production data.

An RDS cluster administrator may not be a native PostgreSQL superuser. The
role scripts use only AWS-supported role attributes and administrative grants.
The RDS administrator must be a role such as `rds_superuser` or a database
owner with permission to create roles and grant the requested privileges.

Create `wm_staging_migrator` by running this script from the maintenance
database as the RDS administrator:

```bash
cd /opt/water-monitoring/backend

psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username <STAGING_DB_ADMIN> \
  --dbname postgres \
  --password \
  --file scripts/create_staging_migration_role.sql
```

Set the migration password interactively:

```bash
psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username <STAGING_DB_ADMIN> \
  --dbname postgres \
  --password
```

In **PostgreSQL psql**:

```sql
\password wm_staging_migrator
\q
```

Create the database in psql:

```sql
CREATE DATABASE water_monitoring_staging
OWNER wm_staging_migrator;
\q
```

On RDS, database creation is normally performed by the RDS administrator. This
is safer than granting `CREATEDB` to the migration role. The migration role
owns the staging database and can then create application objects inside it.

## C2. Run migrations

Create a root-only migration environment file:

```bash
sudo install -m 0600 /dev/null \
  /etc/water-monitoring/migration.env

sudoedit /etc/water-monitoring/migration.env
```

Put only this assignment in it:

```text
DATABASE_URL='postgresql+psycopg://wm_staging_migrator:<URL-ENCODED-PASSWORD>@<STAGING_DB_HOST>:5432/water_monitoring_staging?sslmode=verify-full&sslrootcert=/run/secrets/pg-ca.pem'
```

The migration file must remain mode `0600` and owned by root.

Build the backend image. The backend image now contains:

- `alembic.ini`
- The complete `migrations/` directory
- All migration versions
- `app/`
- `scripts/`
- Python dependencies

The container working directory is `/opt/water-monitoring`. It has no
application-level entrypoint override, and its default command starts FastAPI.

Run Alembic through a one-shot Docker command:

```bash
set -a
. /etc/water-monitoring/migration.env
set +a

cd /opt/water-monitoring/backend

sudo docker build \
  -t water-monitoring-backend:staging \
  -f Dockerfile .

sudo docker run \
  --rm \
  --network host \
  --read-only \
  --tmpfs /tmp \
  --env DATABASE_URL="$DATABASE_URL" \
  --volume /etc/water-monitoring/postgresql-ca.pem:/run/secrets/pg-ca.pem:ro \
  water-monitoring-backend:staging \
  alembic upgrade head
```

Verify the migration head:

```bash
psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username wm_staging_migrator \
  --dbname water_monitoring_staging \
  --password \
  --command "SELECT version_num FROM public.alembic_version;"
```

Expected result:

```text
20261217_04
```

Do not modify or rewrite the existing migration chain.

## C3. Provision least-privilege roles

Run after migration:

```bash
psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username <STAGING_DB_ADMIN> \
  --dbname water_monitoring_staging \
  --password \
  --file scripts/provision_staging_runtime_roles.sql

psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username <STAGING_DB_ADMIN> \
  --dbname water_monitoring_staging \
  --password \
  --file scripts/provision_staging_monitoring_role.sql

psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username <STAGING_DB_ADMIN> \
  --dbname water_monitoring_staging \
  --password \
  --file scripts/provision_staging_backup_role.sql
```

Set passwords interactively:

```bash
psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username <STAGING_DB_ADMIN> \
  --dbname water_monitoring_staging \
  --password
```

In psql:

```sql
\password wm_staging_dashboard_data
\password wm_staging_dashboard_auth
\password wm_staging_login_rate_limit
\password wm_staging_python_api
\password wm_staging_ingestion_worker
\password wm_staging_alert_evaluator
\password wm_staging_replay_protection
\password wm_staging_monitoring
\password wm_staging_backup
\q
```

## C4. RDS privilege boundaries

Supported behavior:

- Create and grant the login roles through an RDS administrative role.
- Keep runtime roles without `SUPERUSER`, `CREATEDB`, `CREATEROLE`,
  `INHERIT`, replication or schema-owner privileges.
- Keep the migration role without `CREATEDB`, `CREATEROLE`,
  `SUPERUSER`, replication or `BYPASSRLS`.
- Keep the dashboard, API, worker and alert roles tenant-safe.
- Keep backup and monitoring roles `BYPASSRLS` only because they perform
  global operational functions.
- Keep tenant RLS enabled and do not grant runtime application roles
  `BYPASSRLS`.

Database creation and role creation may require an RDS administrative role.
Do not attempt native PostgreSQL superuser commands or `ALTER SYSTEM`.

On RDS, if the administrator cannot grant `BYPASSRLS`:

1. Stop provisioning.
2. Request the AWS RDS administrator to create/modify the backup and
   monitoring roles using an authorized administrative role.
3. Keep application runtime roles separate and never weaken RLS.
4. Record the exact privilege blocker and do not use the migration role as a
   monitoring or backup workaround.

Restore requires a separate migration/restore administrator and never the
backup or runtime login.

## C5. Seed synthetic data and create the first administrator

Run only against `water_monitoring_staging`:

```bash
psql --no-psqlrc \
  --host <STAGING_DB_HOST> \
  --port 5432 \
  --username wm_staging_migrator \
  --dbname water_monitoring_staging \
  --password \
  --file deploy/aws/seed_synthetic_staging.sql
```

Create the one-time bootstrap environment:

```bash
sudo install -m 0600 /dev/null \
  /etc/water-monitoring/bootstrap-admin.env

sudoedit /etc/water-monitoring/bootstrap-admin.env
```

It must contain only:

```text
AUTH_DATABASE_URL=postgresql://wm_staging_dashboard_auth:<URL-ENCODED-PASSWORD>@<STAGING_DB_HOST>:5432/water_monitoring_staging?sslmode=verify-full&sslrootcert=/run/secrets/pg-ca.pem
ALLOW_STAGING_ADMIN_BOOTSTRAP=YES
```

Interactive Docker bootstrap requires both `-i` and `-t`:

```bash
sudo docker run \
  --rm \
  --interactive \
  --tty \
  --read-only \
  --tmpfs /tmp \
  --network host \
  --volume /etc/water-monitoring/postgresql-ca.pem:/run/secrets/pg-ca.pem:ro \
  --env-file /etc/water-monitoring/bootstrap-admin.env \
  water-monitoring-backend:staging \
  python scripts/bootstrap_staging_admin.py staging-admin
```

The script requires at least 12 password characters, refuses the wrong database
or role and refuses bootstrap after users already exist.

Delete the environment file after success:

```bash
sudo rm -f /etc/water-monitoring/bootstrap-admin.env
```

# Stage D: application container build and startup

## D1. Configure TLS certificates

For a DNS-validated staging hostname, stop any existing HTTPS proxy before
certificate issuance:

```bash
cd /opt/water-monitoring/backend

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  stop https-proxy
```

Install Certbot through the Ubuntu snap:

```bash
sudo snap install --classic certbot
sudo ln -s /snap/bin/certbot /usr/bin/certbot
sudo certbot certonly --standalone \
  --preferred-challenges http \
  -d <STAGING_HOSTNAME>
```

DNS must resolve to the EC2 public address, and temporary TCP 80 must be
available for the HTTP challenge. TCP 80 is not exposed by Docker Compose and
should be removed from the security group after issuance.

Install the live certificate into root-only staging paths:

```bash
sudo install -d -m 0700 /etc/water-monitoring/tls

sudo install -m 0644 \
  /etc/letsencrypt/live/<STAGING_HOSTNAME>/fullchain.pem \
  /etc/water-monitoring/tls/fullchain.pem

sudo install -m 0600 \
  /etc/letsencrypt/live/<STAGING_HOSTNAME>/privkey.pem \
  /etc/water-monitoring/tls/privkey.pem

sudo install -m 0644 \
  /etc/water-monitoring/postgresql-ca.pem \
  /etc/water-monitoring/tls/postgresql-ca.pem
```

Configure renewal to copy renewed files and restart Nginx:

```bash
sudo sh -c 'cat >/etc/letsencrypt/renewal-hooks/deploy/water-monitoring.sh <<'"'"'EOF'"'"'
#!/usr/bin/env bash
set -euo pipefail

install -m 0644 \
  "/etc/letsencrypt/live/${RENEWED_LINEAGE}/fullchain.pem" \
  /etc/water-monitoring/tls/fullchain.pem

install -m 0600 \
  "/etc/letsencrypt/live/${RENEWED_LINEAGE}/privkey.pem" \
  /etc/water-monitoring/tls/privkey.pem

cd /opt/water-monitoring/backend
docker compose --env-file staging.env \
  -f docker-compose.staging.example.yml \
  restart https-proxy
EOF'

sudo chmod 0755 \
  /etc/letsencrypt/renewal-hooks/deploy/water-monitoring.sh

sudo certbot renew --dry-run
```

The exact renew hook path and RENEWED_LINEAGE behavior must be checked by a
dry run on the actual Linux host. Remove temporary TCP 80 after successful
issuance.

## D2. Configure the application environment

```bash
cd /opt/water-monitoring/backend

sudo cp staging.env.example staging.env
sudo chown root:root staging.env
sudo chmod 0600 staging.env
sudoedit staging.env
```

Required names:

```text
APP_ORIGIN
DASHBOARD_DATABASE_URL
AUTH_DATABASE_URL
AUTH_RATE_LIMIT_DATABASE_URL
API_DATABASE_URL
WORKER_DATABASE_URL
ALERT_DATABASE_URL
ASSERTION_REPLAY_DATABASE_URL
PYTHON_SERVICE_TOKEN
PYTHON_SCOPE_SECRET
SESSION_SECRET
AUTH_TRUSTED_CLIENT_IP_SECRET
AUTHORIZED_TEST_FILENAME
ALERT_EVALUATION_INTERVAL_SECONDS
TLS_CERT_HOST_PATH
TLS_KEY_HOST_PATH
DB_CA_CERT_HOST_PATH
INGESTION_STATE_HOST_PATH
```

Set:

```text
APP_ORIGIN=https://<STAGING_HOSTNAME>
TLS_CERT_HOST_PATH=/etc/water-monitoring/tls/fullchain.pem
TLS_KEY_HOST_PATH=/etc/water-monitoring/tls/privkey.pem
DB_CA_CERT_HOST_PATH=/etc/water-monitoring/tls/postgresql-ca.pem
AUTHORIZED_TEST_FILENAME=synthetic_staging.csv
ALERT_EVALUATION_INTERVAL_SECONDS=5
```

Use URL-encoded passwords and distinct random values for the secrets.

Do not print resolved Docker Compose configuration. Use quiet validation:

```bash
sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  config --quiet
```

## D3. Configure persistent worker storage

```bash
sudo install -d -m 0750 \
  /srv/water-monitoring/ingestion-state

cd /opt/water-monitoring/backend

WORKER_UID=$(
  sudo docker run --rm --entrypoint python \
    water-monitoring-backend:staging \
    -c 'import os; print(os.getuid())'
)

WORKER_GID=$(
  sudo docker run --rm --entrypoint python \
    water-monitoring-backend:staging \
    -c 'import os; print(os.getgid())'
)

sudo chown -R "$WORKER_UID:$WORKER_GID" \
  /srv/water-monitoring/ingestion-state

sudo chmod 0750 \
  /srv/water-monitoring/ingestion-state
```

Set:

```text
INGESTION_STATE_HOST_PATH=/srv/water-monitoring/ingestion-state
```

The worker runs as a non-root user and requires writable queue, checkpoint,
lock and raw archive paths.

## D4. Build and start

Build separately to reduce memory pressure:

```bash
cd /opt/water-monitoring/backend

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  build api

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  build dashboard
```

The Compose image names are:

- `water-monitoring-backend:staging`
- `water-monitoring-dashboard:staging`

Start:

```bash
sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  up -d

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  ps

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  logs --tail=100
```

Inspect health:

```bash
cd /opt/water-monitoring/backend

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  exec api python -c \
  "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:10000/health/live', timeout=3).status)"

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  exec api python -c \
  "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:10000/health/ready', timeout=3).status)"

for service in \
  api dashboard ingestion-worker \
  alert-evaluator trusted-ingress https-proxy
do
  id=$(
    sudo docker compose \
      --env-file staging.env \
      -f docker-compose.staging.example.yml \
      ps -q "$service"
  )

  test -n "$id" ||
    { echo "$service has no container"; exit 1; }

  sudo docker inspect \
    --format '{{.Name}} {{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}' \
    "$id"
done
```

The Docker Compose `exec` commands check liveness/readiness from inside the
private API network. `/health/live` is liveness. `/health/ready` is readiness
and requires database/API configuration. No host port is published.

The public unauthenticated session request is:

```bash
curl --fail-with-body \
  https://<STAGING_HOSTNAME>/api/auth/session
```

The correct unauthenticated result is HTTP 401. An HTTPS/TLS failure is not
successful authentication.

# Stage E: private dashboard login and synthetic ingestion

## E1. Sign in

Open:

```text
https://<STAGING_HOSTNAME>/login
```

Sign in with the synthetic staging administrator created during Stage C.
Do not place the password in a URL or shell command.

The session endpoint should show the authenticated user and role. The dashboard
must show only synthetic staging tenant data.

## E2. Put in the synthetic CSV

Copy the fixture to the incoming directory:

```bash
sudo install -d -m 0750 \
  /srv/water-monitoring/ingestion-state/incoming

sudo install -d -m 0755 \
  /srv/water-monitoring/ingestion-state/raw-archive

sudo install -m 0640 \
  /tmp/synthetic_staging.csv \
  /srv/water-monitoring/ingestion-state/incoming/synthetic_staging.csv

sudo chown \
  "$WORKER_UID:$WORKER_GID" \
  /srv/water-monitoring/ingestion-state/incoming/synthetic_staging.csv
```

Wait for the worker stability interval:

```bash
sleep 40

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  logs --tail=100 ingestion-worker
```

Verify raw archive output:

```bash
sudo find \
  /srv/water-monitoring/ingestion-state/raw-archive \
  -type f -print
```

Verify through the dashboard:

- Dashboard loads
- `STAGING_SYNTHETIC_001` is visible
- Historical, graphical and parameter reports show synthetic values
- Raw unit strings are synthetic
- No real historical, Ashadeep or non-staging data is visible

The worker and alert evaluator are healthy only when their heartbeat records
remain recent and Docker health reports healthy.

# Stage F: backups, CloudWatch and continuous operation

## F1. Prepare private S3 and KMS

Create a private S3 bucket in `ap-south-1` with:

- Block Public Access
- Versioning
- SSE-KMS encryption
- A customer-managed staging KMS key
- Lifecycle and retention rules approved for staging

The EC2 instance role may allow only:

- List the staging bucket
- Read/write required backup prefixes
- Encrypt/decrypt with the staging backup KMS key

Do not place AWS access keys in files or containers.

## F2. Configure the backup script

```bash
sudo install -d -m 0750 \
  /usr/local/lib/water-monitoring

sudo install -d -m 0700 \
  /var/lib/water-monitoring/backups

sudo cp deploy/aws/backup.env.example \
  /etc/water-monitoring/backup.env

sudoedit /etc/water-monitoring/backup.env
sudoedit /etc/water-monitoring/backup.pgpass

sudo chmod 0600 \
  /etc/water-monitoring/backup.env \
  /etc/water-monitoring/backup.pgpass
```

The backup environment requires:

```text
AWS_REGION=ap-south-1
PGHOST=<STAGING_DB_HOST>
PGPORT=5432
PGDATABASE=water_monitoring_staging
PGUSER=wm_staging_backup
PGPASSFILE=/etc/water-monitoring/backup.pgpass
PGSSLMODE=verify-full
PGSSLROOTCERT=/etc/water-monitoring/postgresql-ca.pem
BACKUP_BUCKET=<PRIVATE_STAGING_BUCKET>
BACKUP_KMS_KEY_ID=<STAGING_KMS_KEY_ARN>
RAW_STORAGE_DIR=/srv/water-monitoring/ingestion-state/raw-archive
BACKUP_WORK_DIR=/var/lib/water-monitoring/backups
```

The PostgreSQL password file format is:

```text
<STAGING_DB_HOST>:5432:water_monitoring_staging:wm_staging_backup:<PASSWORD>
```

Install and enable the backup timer:

```bash
sudo install -m 0750 \
  scripts/staging_backup.sh \
  /usr/local/lib/water-monitoring/staging_backup.sh

sudo install -m 0644 \
  deploy/aws/water-monitoring-backup.service \
  /etc/systemd/system/

sudo install -m 0644 \
  deploy/aws/water-monitoring-backup.timer \
  /etc/systemd/system/

sudo systemctl daemon-reload
sudo systemctl enable --now water-monitoring-backup.timer

sudo systemctl start water-monitoring-backup.service
sudo systemctl status water-monitoring-backup.service
sudo journalctl -u water-monitoring-backup.service --since today
```

The backup script creates a timestamped PostgreSQL dump, verifies the local and
S3 checksums and uploads the raw archive with a raw-file SHA-256 manifest.

## F3. Restore drill

Use a new empty staging restore database.

```bash
UTC_TIMESTAMP='replace-with-the-exact-backup-timestamp'
DUMP="water-monitoring-${UTC_TIMESTAMP}.dump"
MANIFEST="water-monitoring-${UTC_TIMESTAMP}.sha256"
RAW_MANIFEST="raw-files-${UTC_TIMESTAMP}.sha256"

RESTORE_DIR="$HOME/water-monitoring-restore"
mkdir -p "$RESTORE_DIR/raw-archive"
chmod 0700 "$RESTORE_DIR" "$RESTORE_DIR/raw-archive"
cd "$RESTORE_DIR"

aws s3 cp \
  "s3://<BUCKET>/postgres/${UTC_TIMESTAMP}/${DUMP}" .

aws s3 cp \
  "s3://<BUCKET>/manifests/${UTC_TIMESTAMP}/${MANIFEST}" .

sha256sum -c "$MANIFEST"

pg_restore --no-owner --exit-on-error \
  --dbname="$RESTORE_DATABASE_URL" "$DUMP"

aws s3 cp \
  "s3://<BUCKET>/manifests/${UTC_TIMESTAMP}/${RAW_MANIFEST}" .

aws s3 sync \
  "s3://<BUCKET>/raw/" \
  "$RESTORE_DIR/raw-archive/" \
  --no-follow-symlinks

(cd "$RESTORE_DIR/raw-archive" &&
  sha256sum -c "../${RAW_MANIFEST}")
```

Do not use `--clean` on a live database. Reapply reviewed role grants on the
restored clone and validate migration head, RLS, row counts and raw-file hashes.

## F4. Configure CloudWatch

Install the agent:

```bash
wget -O /tmp/amazon-cloudwatch-agent.deb \
  https://amazoncloudwatch-agent.s3.amazonaws.com/ubuntu/amd64/latest/amazon-cloudwatch-agent.deb

sudo dpkg -i /tmp/amazon-cloudwatch-agent.deb
```

Pre-create and retain:

- `/water-monitoring/staging/containers`
- `/water-monitoring/staging/host`
- `/water-monitoring/staging/worker`

Install the agent configuration:

```bash
sudo install -m 0644 \
  deploy/aws/cloudwatch-agent.json \
  /opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json

sudo /opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl \
  -a fetch-config -m ec2 \
  -c file:/opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json \
  -s
```

Configure the monitoring environment:

```bash
sudo cp deploy/aws/monitoring.env.example \
  /etc/water-monitoring/monitoring.env

sudoedit /etc/water-monitoring/monitoring.env
sudoedit /etc/water-monitoring/monitoring.pgpass

sudo chmod 0600 \
  /etc/water-monitoring/monitoring.env \
  /etc/water-monitoring/monitoring.pgpass
```

Required monitoring values:

```text
AWS_REGION=ap-south-1
INSTANCE_ID=<EC2_INSTANCE_ID>
PGHOST=<STAGING_DB_HOST>
PGPORT=5432
PGDATABASE=water_monitoring_staging
PGUSER=wm_staging_monitoring
PGPASSFILE=/etc/water-monitoring/monitoring.pgpass
PGSSLMODE=verify-full
PGSSLROOTCERT=/etc/water-monitoring/postgresql-ca.pem
```

Install the metrics publisher:

```bash
sudo install -m 0750 \
  scripts/publish_staging_metrics.sh \
  /usr/local/lib/water-monitoring/publish_staging_metrics.sh

sudo install -m 0644 \
  deploy/aws/water-monitoring-metrics.service \
  /etc/systemd/system/

sudo install -m 0644 \
  deploy/aws/water-monitoring-metrics.timer \
  /etc/systemd/system/

sudo systemctl daemon-reload
sudo systemctl enable --now water-monitoring-metrics.timer
sudo systemctl start water-monitoring-metrics.service

sudo systemctl status water-monitoring-metrics.service
sudo journalctl -u water-monitoring-metrics.service --since today
```

Create CloudWatch alarms for:

- Database unavailable
- Stale ingestion worker heartbeat
- Stale alert worker heartbeat
- Growing queue
- Failed ingestion
- Stale latest reading
- EC2 system status
- Root disk usage
- RDS availability, storage and connections
- CloudWatch agent/log delivery failures

Set numeric thresholds only after observing synthetic staging traffic.

Restrict the instance profile to:

- SSM managed-instance operations
- `PutMetricData` for `WaterMonitoring/Staging`
- Host metrics and the approved CloudWatch log groups
- S3 list/read/write only for the staging backup bucket/prefixes
- KMS decrypt/data-key operations only for the staging backup key

# Restart, rollback and shutdown

Restart a service after inspecting logs:

```bash
sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  restart <service>
```

Record image IDs before upgrading:

```bash
sudo docker image inspect \
  water-monitoring-backend:staging \
  --format '{{.Id}}'

sudo docker image inspect \
  water-monitoring-dashboard:staging \
  --format '{{.Id}}'
```

Rollback application-only changes:

```bash
sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  stop

sudo docker tag \
  <PREVIOUS_BACKEND_IMAGE_ID> \
  water-monitoring-backend:staging

sudo docker tag \
  <PREVIOUS_DASHBOARD_IMAGE_ID> \
  water-monitoring-dashboard:staging

sudo docker compose \
  --env-file staging.env \
  -f docker-compose.staging.example.yml \
  up -d --no-build
```

Never use `docker compose down -v` for routine rollback.

Preserve PostgreSQL, the ingestion-state directory, raw archive, worker queue,
checkpoints and S3 backups.

Before shutdown:

1. Stop Compose services.
2. Confirm no ingestion or alert cycle is active.
3. Run and verify the backup.
4. Stop the EC2 instance.
5. Do not terminate resources until the account owner approves deletion.

# Readiness boundaries

Docker image builds and container startup remain untested on the local host.
All EC2, RDS, S3, DNS, HTTPS, backup and CloudWatch commands require execution
and verification on Linux/AWS staging.

This guide does not establish industrial production readiness. It establishes
an isolated synthetic staging configuration only.
