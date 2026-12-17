-- Execute only after explicit authorization, connected to water-monitoring.
-- This creates a worker-only role; it does not alter existing roles.
BEGIN;

CREATE ROLE wm_python_ingest
    LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT CONNECT ON DATABASE "water-monitoring" TO wm_python_ingest;
GRANT USAGE ON SCHEMA public TO wm_python_ingest;

GRANT INSERT ON TABLE public.devices, public.readings, public.raw_files
    TO wm_python_ingest;
GRANT SELECT (device_id, organization_id, site_id) ON TABLE public.devices
    TO wm_python_ingest;
GRANT SELECT (
    id, device_id, recorded_at, source_type, flow_rate, total_volume,
    flow_unit, volume_unit, status, raw_file_id
) ON TABLE public.readings
    TO wm_python_ingest;
GRANT SELECT (id, source_type, file_hash, processing_status) ON TABLE public.raw_files
    TO wm_python_ingest;
GRANT UPDATE (processing_status, processed_at) ON TABLE public.raw_files
    TO wm_python_ingest;
GRANT SELECT (
    code, value_kind, default_unit, validation_min, validation_max, active
) ON TABLE public.monitoring_parameters
    TO wm_python_ingest;
GRANT SELECT (
    reading_id, parameter_code, raw_value, validated_numeric_value,
    validated_text_value, unit, quality_flag, calibration_metadata
) ON TABLE public.reading_parameter_values
    TO wm_python_ingest;
GRANT INSERT ON TABLE public.reading_parameter_values
    TO wm_python_ingest;

GRANT SELECT, INSERT, UPDATE ON TABLE
    public.ingestion_outbox, public.ingestion_checkpoints,
    public.ingestion_worker_heartbeats
    TO wm_python_ingest;

GRANT USAGE ON SEQUENCE
    public.readings_id_seq, public.raw_files_id_seq, public.ingestion_outbox_id_seq
    TO wm_python_ingest;

COMMIT;
