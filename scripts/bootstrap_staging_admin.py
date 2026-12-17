from __future__ import annotations

import base64
import getpass
import hashlib
import os
import re
import sys
from uuid import uuid4

from sqlalchemy import text

from app.database import create_database_engine


DATABASE_NAME = "water_monitoring_staging"
DATABASE_ROLE = "wm_staging_dashboard_auth"
BOOTSTRAP_LOCK_NAMESPACE = 1836018818
USERNAME_PATTERN = re.compile(r"^[A-Za-z0-9._@+-]{1,64}$")


def _encode_urlsafe(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def hash_dashboard_password(password: str) -> str:
    salt = os.urandom(16)
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=32768,
        r=8,
        p=1,
        dklen=64,
        maxmem=64 * 1024 * 1024,
    )
    return (
        f"scrypt$32768$8$1$"
        f"{_encode_urlsafe(salt)}${_encode_urlsafe(derived)}"
    )


def create_initial_staging_admin(username: str) -> None:
    if os.environ.get("ALLOW_STAGING_ADMIN_BOOTSTRAP") != "YES":
        raise RuntimeError("Set ALLOW_STAGING_ADMIN_BOOTSTRAP=YES for this one-time action")
    database_url = os.environ.get("AUTH_DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("AUTH_DATABASE_URL is not configured")
    normalized_username = username.strip()
    if not USERNAME_PATTERN.fullmatch(normalized_username):
        raise ValueError("Username must contain 1-64 permitted characters")

    password = getpass.getpass("Initial Super Admin password (12+ characters): ")
    confirmation = getpass.getpass("Confirm password: ")
    if len(password) < 12:
        raise ValueError("Password must contain at least 12 characters")
    if password != confirmation:
        raise ValueError("Passwords do not match")

    engine = create_database_engine(database_url)
    user_id = str(uuid4())
    try:
        with engine.begin() as connection:
            identity = connection.execute(text("""
                SELECT current_database() AS database_name, current_user AS role_name
            """)).one()
            if identity.database_name != DATABASE_NAME or identity.role_name != DATABASE_ROLE:
                raise RuntimeError("Refusing bootstrap outside the dedicated staging database role")

            connection.execute(
                text("SELECT pg_advisory_xact_lock(:namespace, 2)"),
                {"namespace": BOOTSTRAP_LOCK_NAMESPACE},
            )
            existing_users = connection.execute(
                text("SELECT count(*) FROM public.app_users")
            ).scalar_one()
            if existing_users:
                raise RuntimeError("Staging bootstrap is one-time and users already exist")

            connection.execute(text("""
                INSERT INTO public.app_users
                    (id, username, username_normalized, password_hash, role,
                     organization_id, site_id)
                VALUES
                    (:id, :username, :username_normalized, :password_hash,
                     'super_admin', NULL, NULL)
            """), {
                "id": user_id,
                "username": normalized_username,
                "username_normalized": normalized_username.lower(),
                "password_hash": hash_dashboard_password(password),
            })
            connection.execute(text("""
                INSERT INTO public.user_audit_log
                    (actor_user_id, organization_id, action, target_user_id, details)
                VALUES (
                    NULL, NULL, 'staging_bootstrap_admin', :user_id,
                    '{"source":"one_time_staging_bootstrap"}'::jsonb
                )
            """), {"user_id": user_id})
    finally:
        engine.dispose()

    print(f"Created the initial staging Super Admin account for {normalized_username}.")


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python scripts/bootstrap_staging_admin.py USERNAME")
    create_initial_staging_admin(sys.argv[1])


if __name__ == "__main__":
    main()
