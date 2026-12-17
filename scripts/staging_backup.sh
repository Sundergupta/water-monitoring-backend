#!/usr/bin/env bash
set -Eeuo pipefail

required_variables=(
  PGHOST PGPORT PGDATABASE PGUSER PGPASSFILE PGSSLMODE PGSSLROOTCERT
  BACKUP_BUCKET BACKUP_KMS_KEY_ID RAW_STORAGE_DIR
)
for variable in "${required_variables[@]}"; do
  if [[ -z "${!variable:-}" ]]; then
    printf 'Required environment variable is missing: %s\n' "$variable" >&2
    exit 2
  fi
done

if [[ ! -r "$PGPASSFILE" || ! -d "$RAW_STORAGE_DIR" ]]; then
  printf 'Backup credential file or raw archive directory is not accessible\n' >&2
  exit 2
fi

umask 077
work_root="${BACKUP_WORK_DIR:-/var/lib/water-monitoring/backups}"
mkdir -p "$work_root"
chmod 700 "$work_root"
work_dir="$(mktemp -d "$work_root/.backup.XXXXXX")"
trap 'rm -rf -- "$work_dir"' EXIT

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
dump_file="$work_dir/water-monitoring-$timestamp.dump"
dump_manifest="$work_dir/water-monitoring-$timestamp.sha256"
raw_manifest="$work_dir/raw-files-$timestamp.sha256"
dump_key="postgres/$timestamp/$(basename "$dump_file")"
raw_prefix="raw/"
manifest_prefix="manifests/$timestamp/"

pg_dump \
  --no-password \
  --format=custom \
  --no-owner \
  --file="$dump_file"
(cd "$work_dir" && sha256sum "$(basename "$dump_file")") > "$dump_manifest"
expected_checksum="$(openssl dgst -sha256 -binary "$dump_file" | base64 -w 0)"

aws s3 cp "$dump_file" "s3://$BACKUP_BUCKET/$dump_key" \
  --checksum-algorithm SHA256 \
  --sse aws:kms \
  --sse-kms-key-id "$BACKUP_KMS_KEY_ID" \
  --only-show-errors

uploaded_checksum="$(
  aws s3api head-object \
    --bucket "$BACKUP_BUCKET" \
    --key "$dump_key" \
    --checksum-mode ENABLED \
    --query ChecksumSHA256 \
    --output text
)"
if [[ "$uploaded_checksum" != "$expected_checksum" ]]; then
  printf 'PostgreSQL backup checksum verification failed\n' >&2
  exit 1
fi

(
  cd "$RAW_STORAGE_DIR"
  find . -type f -print0 | sort -z | xargs -0 -r sha256sum
) > "$raw_manifest"

aws s3 sync "$RAW_STORAGE_DIR" "s3://$BACKUP_BUCKET/$raw_prefix" \
  --no-follow-symlinks \
  --sse aws:kms \
  --sse-kms-key-id "$BACKUP_KMS_KEY_ID" \
  --only-show-errors
aws s3 cp "$dump_manifest" "s3://$BACKUP_BUCKET/$manifest_prefix" \
  --sse aws:kms \
  --sse-kms-key-id "$BACKUP_KMS_KEY_ID" \
  --only-show-errors
aws s3 cp "$raw_manifest" "s3://$BACKUP_BUCKET/$manifest_prefix" \
  --sse aws:kms \
  --sse-kms-key-id "$BACKUP_KMS_KEY_ID" \
  --only-show-errors

printf 'Verified PostgreSQL snapshot and uploaded raw archive manifests: %s\n' "$timestamp"
