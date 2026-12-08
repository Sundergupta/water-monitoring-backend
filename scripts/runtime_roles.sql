-- Execute only after explicit authorization, connected to water-monitoring.
-- This creates a worker-only role; it does not alter existing roles.
BEGIN;

CREATE ROLE wm_python_ingest
    LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT CONNECT ON DATABASE "water-monitoring" TO wm_python_ingest;
GRANT USAGE ON SCHEMA public TO wm_python_ingest;

GRANT INSERT ON TABLE public.devices, public.readings, public.raw_files
    TO wm_python_ingest;
GRANT SELECT (device_id) ON TABLE public.devices
    TO wm_python_ingest;
GRANT SELECT (device_id, recorded_at, source_type) ON TABLE public.readings
    TO wm_python_ingest;
GRANT SELECT (id, source_type, file_hash) ON TABLE public.raw_files
    TO wm_python_ingest;
GRANT UPDATE (processing_status) ON TABLE public.raw_files
    TO wm_python_ingest;

GRANT USAGE ON SEQUENCE public.readings_id_seq, public.raw_files_id_seq
    TO wm_python_ingest;

COMMIT;
