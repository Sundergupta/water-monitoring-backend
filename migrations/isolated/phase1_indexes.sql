-- Run only against a dedicated PostgreSQL test database.
-- Do not execute against Neon or production.

CREATE INDEX IF NOT EXISTS readings_device_recorded_desc_idx
    ON public.readings (device_id, recorded_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS readings_recorded_desc_idx
    ON public.readings (recorded_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS readings_source_recorded_idx
    ON public.readings (source_type, recorded_at DESC);

CREATE INDEX IF NOT EXISTS devices_name_idx
    ON public.devices (device_name, device_id);

CREATE INDEX IF NOT EXISTS raw_files_status_received_idx
    ON public.raw_files (processing_status);
