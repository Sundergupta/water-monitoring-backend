-- Run only against the isolated or explicitly approved application database.
-- Set the login role password out of band and keep it separate from service and
-- signing secrets.
BEGIN;

DO $role$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='wm_python_replay') THEN
        EXECUTE 'CREATE ROLE wm_python_replay
            NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='wm_python_replay_login') THEN
        EXECUTE 'CREATE ROLE wm_python_replay_login
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT';
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname='wm_python_replay'
          AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
               OR rolreplication OR rolbypassrls)
    ) THEN
        RAISE EXCEPTION 'wm_python_replay exists with unsafe role attributes';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname='wm_python_replay_login'
          AND (NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
               OR rolreplication OR rolbypassrls OR NOT rolinherit)
    ) THEN
        RAISE EXCEPTION 'wm_python_replay_login exists with unsafe role attributes';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM pg_auth_members membership
        JOIN pg_roles login_role ON login_role.oid=membership.member
        JOIN pg_roles granted_role ON granted_role.oid=membership.roleid
        WHERE login_role.rolname='wm_python_replay_login'
          AND granted_role.rolname <> 'wm_python_replay'
    ) THEN
        RAISE EXCEPTION 'wm_python_replay_login has unexpected role memberships';
    END IF;
END
$role$;

DO $grant_connect$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO wm_python_replay_login',
        current_database()
    );
END
$grant_connect$;
GRANT USAGE ON SCHEMA public TO wm_python_replay;
GRANT SELECT (nonce, expires_at), INSERT (nonce, expires_at), DELETE
    ON TABLE public.internal_assertion_nonces TO wm_python_replay;
GRANT wm_python_replay TO wm_python_replay_login;

COMMIT;

-- Configure the password interactively with:
--   psql --no-psqlrc --host 127.0.0.1 --username <database-admin> --dbname <db>
--   \password wm_python_replay_login
-- Use wm_python_replay_login only in ASSERTION_REPLAY_DATABASE_URL.
