-- Run only against a dedicated staging PostgreSQL instance/database.
-- BYPASSRLS is required so pg_dump captures every tenant's rows from FORCE-RLS
-- tables. This login is read-only and must never be used by an app container.
\set ON_ERROR_STOP on

BEGIN;

DO $role$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'wm_staging_backup'
    ) THEN
        EXECUTE 'CREATE ROLE wm_staging_backup
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT
            NOREPLICATION BYPASSRLS';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'wm_staging_backup'
          AND (
              NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
              OR rolinherit OR rolreplication OR NOT rolbypassrls
          )
    ) THEN
        RAISE EXCEPTION 'wm_staging_backup has unexpected role attributes';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_auth_members membership
        JOIN pg_roles member_role ON member_role.oid = membership.member
        WHERE member_role.rolname = 'wm_staging_backup'
    ) THEN
        RAISE EXCEPTION 'wm_staging_backup must not inherit role memberships';
    END IF;
END
$role$;

DO $connect$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO wm_staging_backup',
        current_database()
    );
END
$connect$;

GRANT USAGE ON SCHEMA public TO wm_staging_backup;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO wm_staging_backup;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO wm_staging_backup;

COMMIT;

-- Set its password interactively with: \password wm_staging_backup
-- Restore with the separate migration operator, never this read-only login.
