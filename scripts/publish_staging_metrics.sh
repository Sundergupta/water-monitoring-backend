#!/usr/bin/env bash
set -Eeuo pipefail

: "${AWS_REGION:?Set AWS_REGION}"
: "${INSTANCE_ID:?Set INSTANCE_ID}"
: "${PGHOST:?Set PGHOST}"
: "${PGPORT:?Set PGPORT}"
: "${PGDATABASE:?Set PGDATABASE}"
: "${PGUSER:?Set PGUSER}"
: "${PGPASSFILE:?Set PGPASSFILE}"
: "${PGSSLMODE:?Set PGSSLMODE}"
: "${PGSSLROOTCERT:?Set PGSSLROOTCERT}"

namespace="WaterMonitoring/Staging"
epoch_now="$(date +%s)"

publish_database_unavailable() {
  aws cloudwatch put-metric-data \
    --region "$AWS_REGION" \
    --namespace "$namespace" \
    --metric-data "[{\"MetricName\":\"DatabaseAvailable\",\"Dimensions\":[{\"Name\":\"InstanceId\",\"Value\":\"$INSTANCE_ID\"}],\"Unit\":\"Count\",\"Value\":0}]"
}

if ! psql --no-password --no-psqlrc --quiet --tuples-only --no-align \
    --command 'SELECT 1' >/dev/null 2>&1; then
  publish_database_unavailable
  printf 'Database monitoring query failed\n' >&2
  exit 1
fi

query="
WITH queue AS (
    SELECT count(*) FILTER (
               WHERE state = 'ready' AND available_at <= clock_timestamp()
           )::bigint AS ready_count,
           COALESCE(max(extract(epoch FROM clock_timestamp() - created_at))
               FILTER (WHERE state IN ('ready', 'processing')), 0)::bigint AS oldest_age
    FROM public.ingestion_outbox
), files AS (
    SELECT
        (SELECT count(*) FROM public.raw_files
         WHERE processing_status IN ('failed', 'failed_too_large')) +
        (SELECT count(*) FROM public.uploaded_files
         WHERE processing_status = 'failed') AS failed_count,
        GREATEST(
            COALESCE((SELECT extract(epoch FROM max(processed_at))
                      FROM public.raw_files
                      WHERE processing_status = 'processed'), 0),
            COALESCE((SELECT extract(epoch FROM max(processed_at))
                      FROM public.uploaded_files
                      WHERE processing_status = 'processed'), 0)
        )::bigint AS last_success_epoch
), workers AS (
    SELECT
        COALESCE((SELECT extract(epoch FROM clock_timestamp() - max(last_seen_at))
                  FROM public.ingestion_worker_heartbeats
                  WHERE state = 'running'), 2147483647)::bigint AS ingestion_age,
        COALESCE((SELECT extract(epoch FROM clock_timestamp() - max(last_seen_at))
                  FROM public.alert_evaluator_heartbeats
                  WHERE state = 'running'), 2147483647)::bigint AS alert_age
), readings AS (
    SELECT COALESCE(extract(epoch FROM clock_timestamp() - max(recorded_at)),
                    2147483647)::bigint AS latest_age
    FROM public.readings
)
SELECT queue.ready_count, queue.oldest_age, files.failed_count,
       files.last_success_epoch, workers.ingestion_age, workers.alert_age,
       readings.latest_age
FROM queue CROSS JOIN files CROSS JOIN workers CROSS JOIN readings
"

if ! metrics="$(
  psql --no-password --no-psqlrc --quiet --tuples-only --no-align \
    --field-separator='|' --command "$query" 2>/dev/null
)"; then
  publish_database_unavailable
  printf 'Database metrics query failed; check the restricted monitoring grants\n' >&2
  exit 1
fi

IFS='|' read -r queue_ready queue_oldest failed_files last_success \
  ingestion_age alert_age latest_reading_age <<< "$metrics"
if [[ -z "${queue_ready:-}" || -z "${queue_oldest:-}" || -z "${failed_files:-}" ]]; then
  publish_database_unavailable
  printf 'Database metrics query returned an incomplete row\n' >&2
  exit 1
fi

database_available=1
if [[ "${last_success:-0}" -gt 0 ]]; then
  successful_ingestion_age=$((epoch_now - last_success))
else
  successful_ingestion_age=2147483647
fi

python3 - "$INSTANCE_ID" "$database_available" "$queue_ready" "$queue_oldest" \
  "$failed_files" "$successful_ingestion_age" "$ingestion_age" "$alert_age" \
  "$latest_reading_age" <<'PY' | aws cloudwatch put-metric-data \
    --region "$AWS_REGION" \
    --namespace "$namespace" \
    --metric-data file:///dev/stdin
import json
import sys

instance_id = sys.argv[1]
names = (
    "DatabaseAvailable",
    "QueueReadyBacklog",
    "QueueOldestAgeSeconds",
    "IngestionFailedFiles",
    "LastSuccessfulIngestionAgeSeconds",
    "IngestionWorkerHeartbeatAgeSeconds",
    "AlertEvaluatorHeartbeatAgeSeconds",
    "LatestReadingAgeSeconds",
)
values = [float(value) for value in sys.argv[2:]]
metrics = [
    {
        "MetricName": name,
        "Dimensions": [{"Name": "InstanceId", "Value": instance_id}],
        "Unit": "Count" if name in {
            "DatabaseAvailable", "QueueReadyBacklog", "IngestionFailedFiles"
        } else "Seconds",
        "Value": value,
    }
    for name, value in zip(names, values, strict=True)
]
print(json.dumps(metrics, separators=(",", ":")))
PY

printf 'Published staging availability, queue, worker, ingestion, and reading metrics\n'
