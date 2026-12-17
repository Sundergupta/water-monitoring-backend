-- Run only against the intended database after migrations have been reviewed.
-- Set the login password out of band and keep it separate from other services.
BEGIN;

DO $roles$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='wm_python_alert') THEN
        EXECUTE 'CREATE ROLE wm_python_alert
            NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname='wm_python_alert_login'
    ) THEN
        EXECUTE 'CREATE ROLE wm_python_alert_login
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT';
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname='wm_python_alert'
          AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
               OR rolreplication OR rolbypassrls)
    ) THEN
        RAISE EXCEPTION 'wm_python_alert exists with unsafe role attributes';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname='wm_python_alert_login'
          AND (NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
               OR rolreplication OR rolbypassrls OR NOT rolinherit)
    ) THEN
        RAISE EXCEPTION 'wm_python_alert_login exists with unsafe role attributes';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM pg_auth_members membership
        JOIN pg_roles login_role ON login_role.oid=membership.member
        JOIN pg_roles granted_role ON granted_role.oid=membership.roleid
        WHERE login_role.rolname='wm_python_alert_login'
          AND granted_role.rolname <> 'wm_python_alert'
    ) THEN
        RAISE EXCEPTION 'wm_python_alert_login has unexpected memberships';
    END IF;
END
$roles$;

DO $grant_connect$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO wm_python_alert_login',
        current_database()
    );
END
$grant_connect$;

GRANT USAGE ON SCHEMA public TO wm_python_alert;
GRANT SELECT (id, active) ON public.organizations TO wm_python_alert;
GRANT SELECT (device_id, organization_id, site_id)
    ON public.devices TO wm_python_alert;
GRANT SELECT ON public.alert_rules TO wm_python_alert;
GRANT SELECT (
    id, device_id, recorded_at, organization_id, site_id
) ON public.readings TO wm_python_alert;
GRANT SELECT (
    reading_id, parameter_code, raw_value, validated_numeric_value,
    validated_text_value, quality_flag
) ON public.reading_parameter_values TO wm_python_alert;
GRANT SELECT (
    organization_id, site_id, processing_status, received_at
) ON public.raw_files TO wm_python_alert;
GRANT SELECT (state, last_seen_at)
    ON public.ingestion_worker_heartbeats TO wm_python_alert;

GRANT SELECT, INSERT, UPDATE
    ON public.alerts, public.alert_rule_evaluation_state,
       public.alert_evaluator_heartbeats
    TO wm_python_alert;
GRANT INSERT (
    alert_id, organization_id, site_id, actor_user_id, action, details
) ON public.alert_events TO wm_python_alert;
GRANT USAGE ON SEQUENCE public.alert_events_id_seq TO wm_python_alert;
GRANT wm_python_alert TO wm_python_alert_login;

COMMIT;

-- Configure the password interactively using psql's \password command.
-- Use wm_python_alert_login only for ALERT_DATABASE_URL.
