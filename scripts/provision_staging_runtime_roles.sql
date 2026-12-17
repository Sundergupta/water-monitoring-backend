-- Run only against the dedicated staging database after Alembic migrations.
-- This provisions no passwords; configure each login separately with psql's
-- \password command and store credentials in the staging secret manager.
\set ON_ERROR_STOP on

BEGIN;

DO $roles$
DECLARE
    role_name text;
    role_oid oid;
BEGIN
    FOREACH role_name IN ARRAY ARRAY[
        'wm_staging_dashboard_data',
        'wm_staging_dashboard_auth',
        'wm_staging_login_rate_limit',
        'wm_staging_python_api',
        'wm_staging_ingestion_worker',
        'wm_staging_alert_evaluator',
        'wm_staging_replay_protection'
    ]
    LOOP
        SELECT oid INTO role_oid FROM pg_roles WHERE rolname = role_name;
        IF role_oid IS NULL THEN
            EXECUTE format(
                'CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE '
                'NOINHERIT NOREPLICATION NOBYPASSRLS',
                role_name
            );
        ELSE
            IF EXISTS (
                SELECT 1 FROM pg_roles
                WHERE oid = role_oid
                  AND (
                      NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
                      OR rolinherit OR rolreplication OR rolbypassrls
                  )
            ) THEN
                RAISE EXCEPTION '% has unsafe role attributes', role_name;
            END IF;
            IF EXISTS (
                SELECT 1
                FROM pg_auth_members membership
                WHERE membership.member = role_oid
            ) THEN
                RAISE EXCEPTION '% must not inherit role memberships', role_name;
            END IF;
        END IF;
    END LOOP;
END
$roles$;

DO $connect$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO '
        'wm_staging_dashboard_data, wm_staging_dashboard_auth, '
        'wm_staging_login_rate_limit, wm_staging_python_api, '
        'wm_staging_ingestion_worker, wm_staging_alert_evaluator, '
        'wm_staging_replay_protection',
        current_database()
    );
END
$connect$;

GRANT USAGE ON SCHEMA public TO
    wm_staging_dashboard_data,
    wm_staging_dashboard_auth,
    wm_staging_login_rate_limit,
    wm_staging_python_api,
    wm_staging_ingestion_worker,
    wm_staging_alert_evaluator,
    wm_staging_replay_protection;

GRANT SELECT ON TABLE
    public.devices,
    public.readings,
    public.reading_aggregates,
    public.monitoring_parameters,
    public.reading_parameter_values,
    public.alerts
TO wm_staging_dashboard_data;
GRANT UPDATE (
    state, acknowledged_by, acknowledged_at, resolved_by, resolved_at
) ON TABLE public.alerts TO wm_staging_dashboard_data;
GRANT INSERT (
    alert_id, organization_id, site_id, actor_user_id, action
) ON TABLE public.alert_events TO wm_staging_dashboard_data;
GRANT USAGE ON SEQUENCE public.alert_events_id_seq
    TO wm_staging_dashboard_data;

GRANT SELECT ON TABLE public.app_users TO wm_staging_dashboard_auth;
GRANT INSERT (
    id, username, username_normalized, password_hash, role,
    organization_id, site_id
) ON TABLE public.app_users TO wm_staging_dashboard_auth;
GRANT UPDATE (password_hash, updated_at)
    ON TABLE public.app_users TO wm_staging_dashboard_auth;
GRANT SELECT, INSERT, UPDATE, DELETE
    ON TABLE public.auth_sessions TO wm_staging_dashboard_auth;
GRANT INSERT (
    actor_user_id, organization_id, action, target_user_id, details
) ON TABLE public.user_audit_log TO wm_staging_dashboard_auth;
GRANT USAGE ON SEQUENCE public.user_audit_log_id_seq
    TO wm_staging_dashboard_auth;

GRANT SELECT, INSERT, UPDATE, DELETE
    ON TABLE public.auth_login_rate_limits
    TO wm_staging_login_rate_limit;

GRANT SELECT ON TABLE
    public.devices, public.readings, public.uploaded_files
TO wm_staging_python_api;
GRANT SELECT (processing_status, processed_at)
    ON TABLE public.raw_files TO wm_staging_python_api;
GRANT SELECT (
    state, attempts, available_at, created_at, lease_owner, lease_until
) ON TABLE public.ingestion_outbox TO wm_staging_python_api;
GRANT SELECT (state, last_seen_at)
    ON TABLE public.ingestion_worker_heartbeats TO wm_staging_python_api;

GRANT INSERT ON TABLE
    public.devices, public.readings, public.raw_files,
    public.reading_parameter_values
TO wm_staging_ingestion_worker;
GRANT SELECT (device_id, organization_id, site_id)
    ON TABLE public.devices TO wm_staging_ingestion_worker;
GRANT SELECT (
    id, device_id, recorded_at, source_type, flow_rate, total_volume,
    flow_unit, volume_unit, status, raw_file_id
) ON TABLE public.readings TO wm_staging_ingestion_worker;
GRANT SELECT (id, source_type, file_hash, processing_status)
    ON TABLE public.raw_files TO wm_staging_ingestion_worker;
GRANT UPDATE (processing_status, processed_at)
    ON TABLE public.raw_files TO wm_staging_ingestion_worker;
GRANT SELECT (
    code, value_kind, default_unit, validation_min, validation_max, active
) ON TABLE public.monitoring_parameters TO wm_staging_ingestion_worker;
GRANT SELECT (
    reading_id, parameter_code, raw_value, validated_numeric_value,
    validated_text_value, unit, quality_flag, calibration_metadata
) ON TABLE public.reading_parameter_values TO wm_staging_ingestion_worker;
GRANT SELECT, INSERT, UPDATE
    ON TABLE public.ingestion_outbox, public.ingestion_checkpoints,
       public.ingestion_worker_heartbeats
    TO wm_staging_ingestion_worker;
GRANT USAGE ON SEQUENCE
    public.readings_id_seq, public.raw_files_id_seq, public.ingestion_outbox_id_seq
    TO wm_staging_ingestion_worker;

GRANT SELECT (id, active)
    ON TABLE public.organizations TO wm_staging_alert_evaluator;
GRANT SELECT (device_id, organization_id, site_id)
    ON TABLE public.devices TO wm_staging_alert_evaluator;
GRANT SELECT ON TABLE public.alert_rules TO wm_staging_alert_evaluator;
GRANT SELECT (id, device_id, recorded_at, organization_id, site_id)
    ON TABLE public.readings TO wm_staging_alert_evaluator;
GRANT SELECT (
    reading_id, parameter_code, raw_value, validated_numeric_value,
    validated_text_value, quality_flag
) ON TABLE public.reading_parameter_values TO wm_staging_alert_evaluator;
GRANT SELECT (organization_id, site_id, processing_status, received_at)
    ON TABLE public.raw_files TO wm_staging_alert_evaluator;
GRANT SELECT (state, last_seen_at)
    ON TABLE public.ingestion_worker_heartbeats TO wm_staging_alert_evaluator;
GRANT SELECT, INSERT, UPDATE
    ON TABLE public.alerts, public.alert_rule_evaluation_state,
       public.alert_evaluator_heartbeats
    TO wm_staging_alert_evaluator;
GRANT INSERT (
    alert_id, organization_id, site_id, actor_user_id, action, details
) ON TABLE public.alert_events TO wm_staging_alert_evaluator;
GRANT USAGE ON SEQUENCE public.alert_events_id_seq
    TO wm_staging_alert_evaluator;

GRANT SELECT (nonce, expires_at), INSERT (nonce, expires_at), DELETE
    ON TABLE public.internal_assertion_nonces
    TO wm_staging_replay_protection;

COMMIT;

-- Set each password interactively:
--   \password wm_staging_dashboard_data
--   \password wm_staging_dashboard_auth
--   \password wm_staging_login_rate_limit
--   \password wm_staging_python_api
--   \password wm_staging_ingestion_worker
--   \password wm_staging_alert_evaluator
--   \password wm_staging_replay_protection
