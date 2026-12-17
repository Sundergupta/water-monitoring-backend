-- Isolated PostgreSQL design only. Do not execute against production.

CREATE TABLE IF NOT EXISTS public.readings_v2 (
    id bigserial,
    device_id text NOT NULL,
    recorded_at timestamptz NOT NULL,
    flow_rate numeric,
    total_volume numeric,
    flow_unit text,
    volume_unit text,
    status text,
    source_type text NOT NULL,
    raw_file_id bigint,
    source_row_number integer,
    source_data jsonb,
    PRIMARY KEY (id, recorded_at),
    UNIQUE (device_id, recorded_at, source_type)
) PARTITION BY RANGE (recorded_at);

CREATE TABLE IF NOT EXISTS public.readings_2026_12
    PARTITION OF public.readings_v2
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

CREATE INDEX IF NOT EXISTS readings_v2_device_time_idx
    ON public.readings_2026_12 (device_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS readings_v2_source_time_idx
    ON public.readings_2026_12 (source_type, recorded_at DESC);
