-- Isolated aggregate design only. Do not execute against production.

CREATE TABLE IF NOT EXISTS public.readings_hourly (
    bucket timestamptz NOT NULL,
    device_id text NOT NULL,
    source_type text NOT NULL,
    reading_count bigint NOT NULL,
    flow_min numeric,
    flow_max numeric,
    flow_avg numeric,
    volume_min numeric,
    volume_max numeric,
    PRIMARY KEY (bucket, device_id, source_type)
);

CREATE TABLE IF NOT EXISTS public.readings_daily (
    bucket date NOT NULL,
    device_id text NOT NULL,
    source_type text NOT NULL,
    reading_count bigint NOT NULL,
    flow_min numeric,
    flow_max numeric,
    flow_avg numeric,
    volume_min numeric,
    volume_max numeric,
    PRIMARY KEY (bucket, device_id, source_type)
);

CREATE INDEX IF NOT EXISTS readings_hourly_device_bucket_idx
    ON public.readings_hourly (device_id, bucket DESC);

CREATE INDEX IF NOT EXISTS readings_daily_device_bucket_idx
    ON public.readings_daily (device_id, bucket DESC);
