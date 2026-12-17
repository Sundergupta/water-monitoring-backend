-- Run against the PostgreSQL maintenance database using an administrator.
-- This creates only the staging migration login; set its password separately
-- with psql's \password command. Do not use this role as an application login.
\set ON_ERROR_STOP on

DO $role$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'wm_staging_migrator'
    ) THEN
        EXECUTE 'CREATE ROLE wm_staging_migrator
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT
            NOREPLICATION NOBYPASSRLS';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'wm_staging_migrator'
          AND (
              NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
              OR rolinherit OR rolreplication OR rolbypassrls
          )
    ) THEN
        RAISE EXCEPTION 'wm_staging_migrator has unsafe role attributes';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_auth_members membership
        JOIN pg_roles member_role ON member_role.oid = membership.member
        WHERE member_role.rolname = 'wm_staging_migrator'
    ) THEN
        RAISE EXCEPTION 'wm_staging_migrator must not inherit role memberships';
    END IF;
END
$role$;
