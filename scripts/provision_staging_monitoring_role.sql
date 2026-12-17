-- Run only against the dedicated staging database after Alembic migrations.
-- BYPASSRLS is limited to this read-only telemetry login so the host monitor
-- can calculate global queue/worker/freshness metrics without row payloads.
\set ON_ERROR_STOP on

BEGIN;

DO $role$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'wm_staging_monitoring'
    ) THEN
        EXECUTE 'CREATE ROLE wm_staging_monitoring
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT
            NOREPLICATION BYPASSRLS';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'wm_staging_monitoring'
          AND (
              NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
              OR rolinherit OR rolreplication OR NOT rolbypassrls
          )
    ) THEN
        RAISE EXCEPTION 'wm_staging_monitoring has unexpected role attributes';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_auth_members membership
        JOIN pg_roles member_role ON member_role.oid = membership.member
        WHERE member_role.rolname = 'wm_staging_monitoring'
    ) THEN
        RAISE EXCEPTION 'wm_staging_monitoring must not inherit role memberships';
    END IF;
END
$role$;

DO $connect$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO wm_staging_monitoring',
        current_database()
    );
END
$connect$;

GRANT USAGE ON SCHEMA public TO wm_staging_monitoring;
GRANT SELECT (state, available_at, created_at, lease_until)
    ON TABLE public.ingestion_outbox TO wm_staging_monitoring;
GRANT SELECT (processing_status, processed_at)
    ON TABLE public.raw_files, public.uploaded_files
    TO wm_staging_monitoring;
GRANT SELECT (state, last_seen_at)
    ON TABLE public.ingestion_worker_heartbeats,
              public.alert_evaluator_heartbeats
    TO wm_staging_monitoring;
GRANT SELECT (recorded_at)
    ON TABLE public.readings TO wm_staging_monitoring;

COMMIT;

-- Set its password interactively with: \password wm_staging_monitoring
