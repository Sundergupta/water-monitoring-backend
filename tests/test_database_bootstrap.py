import hashlib
import hmac
import ipaddress
import logging
import os
import re
import secrets
import shutil
import subprocess
import time
import json
import uuid
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import inspect, text
from sqlalchemy.engine import URL

from app.config import SensorParameterMapping, Settings, get_settings
from app.database import create_database_engine
from app.ingestion.postgres_queue import PostgresDurableQueue
from app.ingestion.raw_storage import LocalRawStorage
from app.main import app
from app.workers.file_reader import UniversalFileReader
from scripts.run_worker import validate_worker_role


BOOTSTRAP_URL_ENV = "BOOTSTRAP_TEST_DATABASE_URL"
BOOTSTRAP_DATABASE = "water_monitoring_closure_test"
BACKUP_TABLES = (
    "organizations", "sites", "app_users", "auth_sessions", "user_audit_log",
    "devices", "readings", "raw_files", "uploaded_files", "uploaded_file_rows",
    "ingestion_outbox", "ingestion_checkpoints", "auth_login_attempts",
    "auth_login_rate_limits", "monitoring_parameters", "reading_parameter_values",
    "reading_aggregates", "alert_rules", "alert_rule_evaluation_state",
    "alerts", "alert_events", "ingestion_worker_heartbeats",
    "alert_evaluator_heartbeats",
)


def _postgres_tool(name: str) -> str:
    installed = Path(r"C:\Program Files\PostgreSQL\17\bin") / f"{name}.exe"
    if installed.is_file():
        return str(installed)
    found = shutil.which(name)
    if found:
        return found
    raise RuntimeError(f"PostgreSQL 17 tool unavailable: {name}")


def _pg_tool_environment(database_url: str) -> dict[str, str]:
    parts = urlsplit(database_url)
    database = parts.path.lstrip("/")
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.username != "wm_test"
        or not re.fullmatch(
            r"water_monitoring_(?:test|closure_test|bootstrap_[0-9a-f]{8})",
            database,
        )
    ):
        raise ValueError("PostgreSQL utility URL is not an approved loopback test database")
    environment = os.environ.copy()
    environment["PGPASSWORD"] = unquote(parts.password or "")
    environment["PGSSLMODE"] = "disable"
    return environment


def _create_database(engine, database: str) -> None:
    if not database.replace("_", "").isalnum() or not database.startswith("water_monitoring_"):
        raise ValueError("Invalid generated test database name")
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        connection.exec_driver_sql(f'CREATE DATABASE "{database}" OWNER wm_test')


def _drop_database(engine, database: str) -> None:
    if not database.replace("_", "").isalnum() or not database.startswith("water_monitoring_"):
        raise ValueError("Invalid generated test database name")
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        connection.exec_driver_sql(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')


def _database_url_for(database_url: str, database: str) -> str:
    parts = urlsplit(database_url)
    return URL.create(
        "postgresql+psycopg",
        username=parts.username,
        password=unquote(parts.password or ""),
        host=parts.hostname,
        port=parts.port,
        database=database,
        query={"sslmode": "disable"},
    ).render_as_string(hide_password=False)


def _psql_identity(database_url: str, database: str) -> tuple[str, ...]:
    result = subprocess.run(
        [
            _postgres_tool("psql"), "--no-psqlrc", "--no-password",
            "--host", "127.0.0.1", "--port", "55432",
            "--username", "wm_test", "--dbname", database,
            "--tuples-only", "--no-align", "--field-separator=|",
            "--set=ON_ERROR_STOP=1",
            "--command", """
                SELECT current_database(), current_user, inet_server_addr()::text,
                       inet_server_port(),
                       (SELECT version_num FROM public.alembic_version)
            """,
        ],
        env=_pg_tool_environment(database_url),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(
            f"psql verification failed ({result.returncode}): {result.stderr[-2000:]}"
        )
    identity = tuple(result.stdout.strip().split("|"))
    if (
        len(identity) != 5
        or identity[0] != database
        or identity[1] != "wm_test"
        or not ipaddress.ip_interface(identity[2]).ip.is_loopback
        or identity[3] != "55432"
        or identity[4] != "20261217_04"
    ):
        raise AssertionError("psql reported an unexpected restored database identity")
    return identity


def _signed_service_headers(
    token: str,
    secret: str,
    path: str = "/api/v1/devices",
    query: str = "",
) -> dict[str, str]:
    timestamp = str(int(time.time()))
    nonce = str(uuid.uuid4())
    user_id = "00000000-0000-4000-8000-000000000001"
    session_id = "00000000-0000-4000-8000-000000000002"
    query_hash = hashlib.sha256(query.encode()).hexdigest()
    content_hash = hashlib.sha256(b"").hexdigest()
    payload = (
        f"{timestamp}.super_admin.{user_id}.{session_id}.{nonce}.GET."
        f"{path}.{query_hash}.{content_hash}"
    ).encode()
    signature = hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()
    return {
        "X-Service-Token": token,
        "X-WM-Scope-Role": "super_admin",
        "X-WM-Scope-User": user_id,
        "X-WM-Scope-Session": session_id,
        "X-WM-Scope-Timestamp": timestamp,
        "X-WM-Scope-Nonce": nonce,
        "X-WM-Scope-Query-SHA256": query_hash,
        "X-WM-Scope-Content-SHA256": content_hash,
        "X-WM-Scope-Signature": signature,
    }


def _verified_admin_url() -> str:
    value = os.environ.get(BOOTSTRAP_URL_ENV, "")
    parts = urlsplit(value)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.path.lstrip("/") != BOOTSTRAP_DATABASE
        or parts.username != "wm_test"
    ):
        pytest.skip(
            "Set BOOTSTRAP_TEST_DATABASE_URL to the dedicated local bootstrap database"
        )
    engine = create_database_engine(value)
    try:
        with engine.connect() as connection:
            identity = connection.execute(text("""
                SELECT current_database(), current_user, current_schema(),
                       inet_server_addr()::text, inet_server_port(),
                       current_setting('server_version_num')::integer,
                       current_setting('statement_timeout')
            """)).one()
        address = ipaddress.ip_interface(identity[3]).ip
        if (
            identity[0] != BOOTSTRAP_DATABASE
            or identity[1] != "wm_test"
            or identity[2] != "public"
            or not address.is_loopback
            or identity[4] != 55432
            or identity[5] < 170000
            or identity[6] in ("0", "0ms")
        ):
            pytest.fail("Refusing to test an unverified bootstrap database identity")
    finally:
        engine.dispose()
    return value


def _create_runtime_role(engine, role: str, password: str) -> None:
    if not role.replace("_", "").isalnum() or not role.startswith("wm_bootstrap_"):
        raise ValueError("Invalid generated test role name")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
            f"NOINHERIT PASSWORD '{password}'"
        )


def _clear_prior_bootstrap_fixtures(engine) -> None:
    with engine.begin() as connection:
        raw_ids = connection.execute(text("""
            SELECT id FROM public.raw_files
            WHERE file_name IN (
                'bootstrap_synthetic.csv',
                'test_bootstrap_synthetic.csv'
            )
        """)).scalars().all()
        if raw_ids:
            connection.execute(text("""
                DELETE FROM public.readings WHERE raw_file_id = ANY(:raw_ids)
            """), {"raw_ids": raw_ids})
            connection.execute(text("""
                DELETE FROM public.raw_files WHERE id = ANY(:raw_ids)
            """), {"raw_ids": raw_ids})
        connection.execute(text("""
            DELETE FROM public.ingestion_outbox
            WHERE payload->>'file_name' IN (
                'bootstrap_synthetic.csv',
                'test_bootstrap_synthetic.csv'
            )
        """))
        connection.execute(text("""
            DELETE FROM public.devices AS device
            WHERE device.device_id LIKE 'BOOTSTRAP_%'
              AND NOT EXISTS (
                  SELECT 1 FROM public.readings AS reading
                  WHERE reading.device_id=device.device_id
              )
        """))


def _create_worker_grants(engine, role: str) -> None:
    with engine.begin() as connection:
        connection.exec_driver_sql(
            f"GRANT INSERT ON public.devices, public.readings, public.raw_files "
            f"TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT SELECT (device_id, organization_id, site_id) "
            f"ON public.devices TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT SELECT (id, device_id, recorded_at, source_type, flow_rate, "
            f"total_volume, flow_unit, volume_unit, status, raw_file_id) "
            f"ON public.readings TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT SELECT (id, file_hash, source_type, processing_status) "
            f"ON public.raw_files TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT UPDATE (processing_status, processed_at) "
            f"ON public.raw_files TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT SELECT (code, value_kind, default_unit, validation_min, "
            f"validation_max, active) ON public.monitoring_parameters TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT SELECT (reading_id, parameter_code, raw_value, "
            f"validated_numeric_value, validated_text_value, unit, quality_flag, "
            f"calibration_metadata) ON public.reading_parameter_values TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT INSERT ON public.reading_parameter_values TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT SELECT, INSERT, UPDATE ON public.ingestion_outbox, "
            f"public.ingestion_checkpoints, "
            f"public.ingestion_worker_heartbeats TO {role}"
        )
        connection.exec_driver_sql(
            f"GRANT USAGE ON SEQUENCE public.readings_id_seq, "
            f"public.raw_files_id_seq, public.ingestion_outbox_id_seq TO {role}"
        )


def _schema_metadata(engine) -> dict:
    metadata = {}
    with engine.connect() as connection:
        inspector = inspect(connection)
        for table in BACKUP_TABLES:
            metadata[table] = {
                "unique_constraints": sorted(
                    item["name"] for item in inspector.get_unique_constraints(
                        table, schema="public"
                    ) if item["name"]
                ),
                "check_constraints": sorted(
                    item["name"] for item in inspector.get_check_constraints(
                        table, schema="public"
                    ) if item["name"]
                ),
                "foreign_keys": sorted(
                    item["name"] for item in inspector.get_foreign_keys(
                        table, schema="public"
                    ) if item["name"]
                ),
                "indexes": sorted(
                    item["name"] for item in inspector.get_indexes(
                        table, schema="public"
                    ) if item["name"]
                ),
            }
        table_list = ", ".join(f"'{table}'" for table in BACKUP_TABLES)
        metadata["rls"] = {
            "tables": [
                tuple(row) for row in connection.execute(text(f"""
                    SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname='public' AND c.relname IN ({table_list})
                    ORDER BY c.relname
                """))
            ],
            "policies": [
                tuple(row) for row in connection.execute(text(f"""
                    SELECT tablename, policyname, permissive, roles, cmd, qual, with_check
                    FROM pg_policies
                    WHERE schemaname='public' AND tablename IN ({table_list})
                    ORDER BY tablename, policyname
                """))
            ],
        }
    return metadata


def _create_backup_fixture(engine) -> dict[str, str]:
    suffix = secrets.token_hex(6)
    fixture = {
        "organization_id": str(uuid.uuid4()),
        "site_id": str(uuid.uuid4()),
        "user_id": str(uuid.uuid4()),
        "session_id": str(uuid.uuid4()),
        "rule_id": str(uuid.uuid4()),
        "alert_id": str(uuid.uuid4()),
        "event_id": str(uuid.uuid4()),
        "device_id": f"BACKUP_RESTORE_{suffix}",
        "worker_id": f"backup-restore-alert-{suffix}",
        "username": f"backup-restore-{suffix}",
        "slug": f"backup-restore-{suffix}",
        "token_hash": secrets.token_hex(32),
        "dedupe_key": f"backup-restore:{suffix}",
    }
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO public.organizations (id, name, slug)
            VALUES (:id, 'Synthetic Backup Test Industry', :slug)
        """), {"id": fixture["organization_id"], "slug": fixture["slug"]})
        connection.execute(text("""
            INSERT INTO public.sites (id, organization_id, name, slug)
            VALUES (:id, :organization_id, 'Synthetic Backup Test Site', :slug)
        """), {
            "id": fixture["site_id"],
            "organization_id": fixture["organization_id"],
            "slug": fixture["slug"],
        })
        connection.execute(text("""
            INSERT INTO public.devices
                (device_id, device_name, organization_id, site_id)
            VALUES (:device_id, 'Synthetic Backup Test Device',
                    :organization_id, :site_id)
        """), {
            "device_id": fixture["device_id"],
            "organization_id": fixture["organization_id"],
            "site_id": fixture["site_id"],
        })
        connection.execute(text("""
            INSERT INTO public.app_users
                (id, username, username_normalized, password_hash, role, organization_id)
            VALUES (:id, :username, :username, 'synthetic-only-hash',
                    'viewer', :organization_id)
        """), {
            "id": fixture["user_id"],
            "username": fixture["username"],
            "organization_id": fixture["organization_id"],
        })
        connection.execute(text("""
            INSERT INTO public.auth_sessions (id, user_id, token_hash, expires_at)
            VALUES (:id, :user_id, :token_hash, clock_timestamp() + INTERVAL '1 hour')
        """), {
            "id": fixture["session_id"],
            "user_id": fixture["user_id"],
            "token_hash": fixture["token_hash"],
        })
        connection.execute(text("""
            INSERT INTO public.user_audit_log
                (actor_user_id, organization_id, action, target_user_id, details)
            VALUES (:user_id, :organization_id, 'backup_restore_test',
                    :user_id, '{"fixture":"synthetic"}'::jsonb)
        """), {
            "user_id": fixture["user_id"],
            "organization_id": fixture["organization_id"],
        })
        connection.execute(text("""
            INSERT INTO public.alert_rules
                (id, organization_id, site_id, device_id, event_type, enabled, created_by)
            VALUES (:id, :organization_id, :site_id, :device_id,
                    'worker_failure', false, :user_id)
        """), {
            "id": fixture["rule_id"],
            "organization_id": fixture["organization_id"],
            "site_id": fixture["site_id"],
            "device_id": fixture["device_id"],
            "user_id": fixture["user_id"],
        })
        connection.execute(text("""
            INSERT INTO public.alert_rule_evaluation_state
                (rule_id, evaluation_key, organization_id, site_id, device_id,
                 last_evaluated_at, condition_active)
            VALUES (:rule_id, :device_id, :organization_id, :site_id, :device_id,
                    clock_timestamp(), true)
        """), {
            "rule_id": fixture["rule_id"],
            "device_id": fixture["device_id"],
            "organization_id": fixture["organization_id"],
            "site_id": fixture["site_id"],
        })
        connection.execute(text("""
            INSERT INTO public.alert_evaluator_heartbeats
                (worker_id, state, started_at, last_seen_at, stopped_at, evaluated_at)
            VALUES (:worker_id, 'stopped', clock_timestamp(), clock_timestamp(),
                    clock_timestamp(), clock_timestamp())
        """), {"worker_id": fixture["worker_id"]})
        connection.execute(text("""
            INSERT INTO public.alerts
                (id, organization_id, site_id, device_id, rule_id, event_type,
                 dedupe_key, severity, state, description, acknowledged_by, acknowledged_at)
            VALUES (:id, :organization_id, :site_id, :device_id, :rule_id,
                    'worker_failure', :dedupe_key, 'warning', 'acknowledged',
                    'Synthetic backup verification alert', :user_id, clock_timestamp())
        """), {
            "id": fixture["alert_id"],
            "organization_id": fixture["organization_id"],
            "site_id": fixture["site_id"],
            "device_id": fixture["device_id"],
            "rule_id": fixture["rule_id"],
            "dedupe_key": fixture["dedupe_key"],
            "user_id": fixture["user_id"],
        })
        connection.execute(text("""
            INSERT INTO public.alert_events
                (alert_id, organization_id, site_id, actor_user_id, action, details)
            VALUES (:alert_id, :organization_id, :site_id, :user_id,
                    'created', '{"fixture":"synthetic"}'::jsonb),
                   (:alert_id, :organization_id, :site_id, :user_id,
                    'acknowledged', '{"fixture":"synthetic"}'::jsonb)
        """), {
            "alert_id": fixture["alert_id"],
            "organization_id": fixture["organization_id"],
            "site_id": fixture["site_id"],
            "user_id": fixture["user_id"],
        })
    return fixture


def _remove_backup_fixture(engine, fixture: dict[str, str]) -> None:
    with engine.begin() as connection:
        connection.execute(text(
            "DELETE FROM public.alert_rule_evaluation_state WHERE rule_id=:rule_id"
        ), {"rule_id": fixture["rule_id"]})
        connection.execute(text(
            "DELETE FROM public.alert_events WHERE alert_id=:alert_id"
        ), {"alert_id": fixture["alert_id"]})
        connection.execute(text(
            "DELETE FROM public.alerts WHERE id=:alert_id"
        ), {"alert_id": fixture["alert_id"]})
        connection.execute(text(
            "DELETE FROM public.alert_evaluator_heartbeats WHERE worker_id=:worker_id"
        ), {"worker_id": fixture["worker_id"]})
        connection.execute(text(
            "DELETE FROM public.alert_rules WHERE id=:rule_id"
        ), {"rule_id": fixture["rule_id"]})
        connection.execute(text(
            "DELETE FROM public.auth_sessions WHERE id=:session_id"
        ), {"session_id": fixture["session_id"]})
        connection.execute(text(
            "DELETE FROM public.user_audit_log WHERE target_user_id=:user_id"
        ), {"user_id": fixture["user_id"]})
        connection.execute(text(
            "DELETE FROM public.app_users WHERE id=:user_id"
        ), {"user_id": fixture["user_id"]})
        connection.execute(text(
            "DELETE FROM public.devices WHERE device_id=:device_id"
        ), {"device_id": fixture["device_id"]})
        connection.execute(text(
            "DELETE FROM public.sites WHERE id=:site_id"
        ), {"site_id": fixture["site_id"]})
        connection.execute(text(
            "DELETE FROM public.organizations WHERE id=:organization_id"
        ), {"organization_id": fixture["organization_id"]})


def _backup_fixture_state(engine, fixture: dict[str, str]) -> dict:
    with engine.connect() as connection:
        return {
            "user": tuple(connection.execute(text("""
                SELECT id, username, role, organization_id
                FROM public.app_users WHERE id=:id
            """), {"id": fixture["user_id"]}).one()),
            "session": tuple(connection.execute(text("""
                SELECT id, user_id, token_hash, expires_at, revoked_at
                FROM public.auth_sessions WHERE id=:id
            """), {"id": fixture["session_id"]}).one()),
            "audit_count": int(connection.execute(text("""
                SELECT count(*) FROM public.user_audit_log
                WHERE target_user_id=:user_id AND action='backup_restore_test'
            """), {"user_id": fixture["user_id"]}).scalar_one()),
            "alert": tuple(connection.execute(text("""
                SELECT id, rule_id, event_type, dedupe_key, severity, state
                FROM public.alerts WHERE id=:id
            """), {"id": fixture["alert_id"]}).one()),
            "alert_events": [
                tuple(row) for row in connection.execute(text("""
                    SELECT action, actor_user_id, details
                    FROM public.alert_events
                    WHERE alert_id=:alert_id ORDER BY action
                """), {"alert_id": fixture["alert_id"]})
            ],
            "evaluation_state": tuple(connection.execute(text("""
                SELECT rule_id, evaluation_key, organization_id, site_id,
                       device_id, condition_active
                FROM public.alert_rule_evaluation_state
                WHERE rule_id=:rule_id AND evaluation_key=:evaluation_key
            """), {
                "rule_id": fixture["rule_id"],
                "evaluation_key": fixture["device_id"],
            }).one()),
            "alert_evaluator_heartbeat": tuple(connection.execute(text("""
                SELECT worker_id, state, stopped_at IS NOT NULL, evaluated_at IS NOT NULL
                FROM public.alert_evaluator_heartbeats
                WHERE worker_id=:worker_id
            """), {"worker_id": fixture["worker_id"]}).one()),
        }


def _backup_restore_and_verify(
    engine,
    database_url: str,
    tmp_path: Path,
    settings: Settings,
    storage: LocalRawStorage,
    archived: dict,
    message_id: str,
    digest: str,
    fixture: dict[str, str],
) -> None:
    evidence_root = Path(os.environ.get(
        "BACKUP_RESTORE_EVIDENCE_DIR",
        str(tmp_path / "backup_restore_evidence"),
    )).resolve()
    evidence_root.mkdir(parents=True, exist_ok=True)
    restore_database = f"water_monitoring_restore_{secrets.token_hex(4)}"
    backup_path = evidence_root / f"{restore_database}.dump"

    source_counts = {}
    source_rows = []
    source_parameter_rows = []
    with engine.connect() as connection:
        for table in BACKUP_TABLES:
            source_counts[table] = int(connection.execute(text(
                f"SELECT count(*) FROM public.{table}"
            )).scalar_one())
        source_rows = connection.execute(text("""
            SELECT reading.device_id, reading.recorded_at, reading.flow_rate,
                   reading.total_volume, reading.flow_unit, reading.volume_unit,
                   reading.status, raw_file.file_hash
            FROM public.readings AS reading
            JOIN public.raw_files AS raw_file ON raw_file.id=reading.raw_file_id
            WHERE raw_file.file_hash=:digest
            ORDER BY reading.recorded_at, reading.device_id
        """), {"digest": digest}).all()
        source_parameter_rows = connection.execute(text("""
            SELECT reading.device_id, reading.recorded_at, parameter.parameter_code,
                   parameter.raw_value, parameter.validated_numeric_value::text,
                   parameter.validated_text_value, parameter.unit,
                   parameter.quality_flag, parameter.calibration_metadata
            FROM public.reading_parameter_values AS parameter
            JOIN public.readings AS reading ON reading.id=parameter.reading_id
            JOIN public.raw_files AS raw_file ON raw_file.id=reading.raw_file_id
            WHERE raw_file.file_hash=:digest
            ORDER BY reading.recorded_at, reading.device_id, parameter.parameter_code
        """), {"digest": digest}).all()
    source_fixture_state = _backup_fixture_state(engine, fixture)
    source_schema_metadata = _schema_metadata(engine)
    if (
        len(source_rows) != 2
        or source_counts["readings"] < 2
        or source_fixture_state["audit_count"] != 1
        or len(source_fixture_state["alert_events"]) != 2
    ):
        raise AssertionError("Backup source does not contain the expected synthetic readings")

    source_archive = Path(archived["archive_path"])
    archive_relative = source_archive.relative_to(settings.raw_storage_dir.resolve())
    source_archive_evidence = evidence_root / "source_archives" / archive_relative
    source_archive_evidence.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source_archive, source_archive_evidence)
    if hashlib.sha256(source_archive_evidence.read_bytes()).hexdigest() != digest:
        raise AssertionError("Preserved source archive checksum mismatch")

    parts = urlsplit(database_url)
    database = parts.path.lstrip("/")
    pg_environment = _pg_tool_environment(database_url)
    backup_started = time.perf_counter()
    with backup_path.open("wb") as backup_stream:
        dump = subprocess.run(
            [
                _postgres_tool("pg_dump"), "--format=custom", "--no-owner",
                "--no-acl", "--no-password", "--host", "127.0.0.1", "--port", "55432",
                "--username", "wm_test", "--dbname", database,
            ],
            env=pg_environment,
            stdout=backup_stream,
            stderr=subprocess.PIPE,
            timeout=180,
            check=False,
            text=False,
        )
    if dump.returncode:
        raise RuntimeError(
            f"pg_dump failed ({dump.returncode}): {dump.stderr[-2000:].decode(errors='replace')}"
        )
    backup_seconds = time.perf_counter() - backup_started
    if backup_path.stat().st_size == 0:
        raise AssertionError("pg_dump produced an empty backup")

    restore_started = time.perf_counter()
    restore_database_created = False
    _create_database(engine, restore_database)
    restore_database_created = True
    restore_url = _database_url_for(database_url, restore_database)
    restored_with = subprocess.run(
        [
            _postgres_tool("pg_restore"), "--exit-on-error", "--no-owner",
            "--no-acl", "--no-password", "--host", "127.0.0.1", "--port", "55432",
            "--username", "wm_test", "--dbname", restore_database,
            str(backup_path),
        ],
        env=pg_environment,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    if restored_with.returncode:
        raise RuntimeError(
            f"pg_restore failed ({restored_with.returncode}): "
            f"{restored_with.stderr[-2000:]}"
        )
    restore_database_seconds = time.perf_counter() - restore_started
    psql_identity = _psql_identity(database_url, restore_database)

    restored_engine = create_database_engine(restore_url)
    api_role = f"wm_bootstrap_api_{secrets.token_hex(4)}"
    worker_role = f"wm_bootstrap_worker_{secrets.token_hex(4)}"
    api_password = secrets.token_hex(24)
    worker_password = secrets.token_hex(24)
    api_settings = Settings(
        _env_file=None,
        api_database_url=_role_url_for_database(api_role, api_password, restore_database),
        service_token="restore-test-token",
        python_scope_secret=secrets.token_hex(32),
        assertion_replay_database_url=restore_url,
    )
    restore_archive_root = evidence_root / "restored_archives" / restore_database
    restore_archive = restore_archive_root / archive_relative
    restore_archive.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source_archive_evidence, restore_archive)
    if hashlib.sha256(restore_archive.read_bytes()).hexdigest() != digest:
        raise AssertionError("Restored raw archive checksum mismatch")

    worker_engine = None
    try:
        with restored_engine.connect() as connection:
            identity = connection.execute(text("""
                SELECT current_database(), current_user, current_schema(),
                       inet_server_addr()::text, inet_server_port(),
                       current_setting('server_version_num')::integer,
                       current_setting('statement_timeout')
            """)).one()
            inspector = inspect(connection)
            restored_counts = {
                table: int(connection.execute(text(
                    f"SELECT count(*) FROM public.{table}"
                )).scalar_one())
                for table in source_counts
            }
            revision = connection.execute(text(
                "SELECT version_num FROM public.alembic_version"
            )).scalar_one()
            restored_rows = connection.execute(text("""
                SELECT reading.device_id, reading.recorded_at, reading.flow_rate,
                       reading.total_volume, reading.flow_unit, reading.volume_unit,
                       reading.status, raw_file.file_hash
                FROM public.readings AS reading
                JOIN public.raw_files AS raw_file ON raw_file.id=reading.raw_file_id
                WHERE raw_file.file_hash=:digest
                ORDER BY reading.recorded_at, reading.device_id
            """), {"digest": digest}).all()
            restored_parameter_rows = connection.execute(text("""
                SELECT reading.device_id, reading.recorded_at, parameter.parameter_code,
                       parameter.raw_value, parameter.validated_numeric_value::text,
                       parameter.validated_text_value, parameter.unit,
                       parameter.quality_flag, parameter.calibration_metadata
                FROM public.reading_parameter_values AS parameter
                JOIN public.readings AS reading ON reading.id=parameter.reading_id
                JOIN public.raw_files AS raw_file ON raw_file.id=reading.raw_file_id
                WHERE raw_file.file_hash=:digest
                ORDER BY reading.recorded_at, reading.device_id, parameter.parameter_code
            """), {"digest": digest}).all()
            checkpoint_before_replay = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints WHERE file_hash=:digest
            """), {"digest": digest}).one()
            constraints = {
                table: sorted(
                    item["name"] for item in inspector.get_unique_constraints(
                        table, schema="public"
                    ) if item["name"]
                )
                for table in ("readings", "raw_files", "ingestion_outbox")
            }
            indexes = {
                table: sorted(
                    item["name"] for item in inspector.get_indexes(
                        table, schema="public"
                    ) if item["name"]
                )
                for table in ("devices", "readings", "raw_files", "ingestion_outbox")
            }
        restored_schema_metadata = _schema_metadata(restored_engine)
        restored_fixture_state = _backup_fixture_state(restored_engine, fixture)
        address = ipaddress.ip_interface(identity[3]).ip
        if (
            identity[0] != restore_database
            or identity[1] != "wm_test"
            or identity[2] != "public"
            or not address.is_loopback
            or identity[4] != 55432
            or identity[5] < 170000
            or identity[6] != "30s"
            or revision != "20261217_04"
            or restored_counts != source_counts
            or restored_rows != source_rows
            or restored_parameter_rows != source_parameter_rows
            or checkpoint_before_replay != (2, 2)
            or restored_fixture_state != source_fixture_state
            or restored_schema_metadata != source_schema_metadata
        ):
            raise AssertionError("Restored database does not match the verified source")

        with restored_engine.begin() as connection:
            connection.exec_driver_sql(
                f"CREATE ROLE {api_role} LOGIN NOSUPERUSER NOCREATEDB "
                f"NOCREATEROLE NOINHERIT PASSWORD '{api_password}'"
            )
            connection.exec_driver_sql(
                f"CREATE ROLE {worker_role} LOGIN NOSUPERUSER NOCREATEDB "
                f"NOCREATEROLE NOINHERIT PASSWORD '{worker_password}'"
            )
            connection.exec_driver_sql(
                f"GRANT SELECT ON public.devices, public.readings, "
                f"public.uploaded_files, public.raw_files, "
                f"public.ingestion_outbox, "
                f"public.ingestion_worker_heartbeats TO {api_role}"
            )
        _create_worker_grants(restored_engine, worker_role)

        app.dependency_overrides[get_settings] = lambda: api_settings
        try:
            with TestClient(app) as client:
                if client.get("/health/ready").status_code != 200:
                    raise AssertionError("Restored API readiness did not return HTTP 200")
                response = client.get(
                    "/api/v1/devices",
                    headers=_signed_service_headers(
                        api_settings.service_token,
                        api_settings.python_scope_secret,
                    ),
                )
                if (
                    response.status_code != 200
                    or not any(
                        item.get("device_id") == fixture["device_id"]
                        for item in response.json()
                    )
                ):
                    raise AssertionError("Restored API did not return its synthetic device")
        finally:
            app.dependency_overrides.clear()

        worker_engine = create_database_engine(
            _role_url_for_database(worker_role, worker_password, restore_database),
            principal="ingestion_worker",
        )
        validate_worker_role(worker_engine)
        with restored_engine.begin() as connection:
            connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET payload=jsonb_set(
                        payload, '{archive_path}',
                        to_jsonb(CAST(:archive_path AS text)), true
                    ),
                    state='ready', attempts=0, available_at=now(),
                    lease_owner=NULL, lease_token=NULL, lease_until=NULL,
                    error=NULL, updated_at=now()
                WHERE message_id=:message_id AND state='done'
            """), {
                "archive_path": str(restore_archive),
                "message_id": message_id,
            })
        replay_settings = settings.model_copy(update={
            "database_url": restore_url,
            "worker_database_url": _role_url_for_database(
                worker_role, worker_password, restore_database
            ),
            "raw_storage_dir": restore_archive_root,
            "state_db": tmp_path / "restored-worker.sqlite",
        })
        replay_reader = UniversalFileReader(
            replay_settings,
            worker_engine,
            logging.getLogger("backup-restore-replay"),
        )
        if replay_reader.process_next() is not True:
            raise AssertionError("Safe replay after restore did not process its queue item")
        if LocalRawStorage(restore_archive_root).replay(str(restore_archive)) != storage.replay(
            archived["archive_path"]
        ):
            raise AssertionError("Restored archive bytes differ from the original archive")

        with restored_engine.connect() as connection:
            replayed_rows = connection.execute(text("""
                SELECT reading.device_id, reading.recorded_at, reading.flow_rate,
                       reading.total_volume, reading.flow_unit, reading.volume_unit,
                       reading.status, raw_file.file_hash
                FROM public.readings AS reading
                JOIN public.raw_files AS raw_file ON raw_file.id=reading.raw_file_id
                WHERE raw_file.file_hash=:digest
                ORDER BY reading.recorded_at, reading.device_id
            """), {"digest": digest}).all()
            replayed_parameter_rows = connection.execute(text("""
                SELECT reading.device_id, reading.recorded_at, parameter.parameter_code,
                       parameter.raw_value, parameter.validated_numeric_value::text,
                       parameter.validated_text_value, parameter.unit,
                       parameter.quality_flag, parameter.calibration_metadata
                FROM public.reading_parameter_values AS parameter
                JOIN public.readings AS reading ON reading.id=parameter.reading_id
                JOIN public.raw_files AS raw_file ON raw_file.id=reading.raw_file_id
                WHERE raw_file.file_hash=:digest
                ORDER BY reading.recorded_at, reading.device_id, parameter.parameter_code
            """), {"digest": digest}).all()
            replayed_checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints WHERE file_hash=:digest
            """), {"digest": digest}).one()
            queue_state = connection.execute(text("""
                SELECT state FROM public.ingestion_outbox
                WHERE message_id=:message_id
            """), {"message_id": message_id}).scalar_one()
            raw_status = connection.execute(text("""
                SELECT processing_status FROM public.raw_files WHERE file_hash=:digest
            """), {"digest": digest}).scalar_one()
        if (
            replayed_rows != source_rows
            or replayed_parameter_rows != source_parameter_rows
            or replayed_checkpoint != checkpoint_before_replay
            or queue_state != "done"
            or raw_status != "processed"
        ):
            raise AssertionError("Restored replay changed durable data or failed to acknowledge")

        evidence = {
            "source_database": database,
            "restore_database": restore_database,
            "postgresql_major": 17,
            "alembic_revision": revision,
            "psql_restore_identity_verified": (
                psql_identity[0] == restore_database
                and psql_identity[4] == revision
            ),
            "source_table_counts": source_counts,
            "restored_table_counts": restored_counts,
            "reading_value_and_provenance_match": replayed_rows == source_rows,
            "sensor_parameter_values_match": (
                replayed_parameter_rows == source_parameter_rows
            ),
            "checkpoint_before_replay": list(checkpoint_before_replay),
            "checkpoint_after_replay": list(replayed_checkpoint),
            "queue_state_after_replay": queue_state,
            "raw_file_status_after_replay": raw_status,
            "archive_sha256": digest,
            "archive_bytes_verified": True,
            "backup_seconds": backup_seconds,
            "database_restore_seconds": restore_database_seconds,
            "backup_bytes": backup_path.stat().st_size,
            "backup_file": backup_path.name,
            "source_archive_file": source_archive_evidence.name,
            "restored_archive_file": restore_archive.name,
            "constraints": constraints,
            "indexes": indexes,
            "authenticated_user_session_audit_and_alert_history_match": (
                restored_fixture_state == source_fixture_state
            ),
            "schema_metadata_matches_source": (
                restored_schema_metadata == source_schema_metadata
            ),
        }
        (evidence_root / "backup_restore_summary.json").write_text(
            json.dumps(evidence, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    finally:
        app.dependency_overrides.clear()
        if worker_engine is not None:
            worker_engine.dispose()
        try:
            with restored_engine.begin() as connection:
                roles = set(connection.execute(text("""
                    SELECT rolname FROM pg_roles WHERE rolname IN (:api_role, :worker_role)
                """), {"api_role": api_role, "worker_role": worker_role}).scalars())
                for role in roles:
                    connection.exec_driver_sql(f"DROP OWNED BY {role}")
                    connection.exec_driver_sql(f"DROP ROLE {role}")
        finally:
            restored_engine.dispose()
            if restore_database_created:
                _drop_database(engine, restore_database)


def _role_url_for_database(role: str, password: str, database: str) -> str:
    return URL.create(
        "postgresql+psycopg",
        username=role,
        password=password,
        host="127.0.0.1",
        port=55432,
        database=database,
        query={"sslmode": "disable"},
    ).render_as_string(hide_password=False)


def test_uninitialized_database_returns_clear_api_and_worker_errors():
    admin_url = _verified_admin_url()
    admin_engine = create_database_engine(admin_url)
    empty_database = f"water_monitoring_empty_{secrets.token_hex(4)}"
    _create_database(admin_engine, empty_database)
    empty_url = _database_url_for(admin_url, empty_database)
    settings = Settings(_env_file=None, api_database_url=empty_url)
    app.dependency_overrides[get_settings] = lambda: settings
    empty_engine = create_database_engine(empty_url)
    try:
        with TestClient(app) as client:
            response = client.get("/health/ready")
            assert response.status_code == 503
            assert "Required database tables are missing" in response.json()["detail"]
            assert "run Alembic migrations" in response.json()["detail"]

        with pytest.raises(RuntimeError, match="Worker database schema is incomplete"):
            validate_worker_role(empty_engine)
    finally:
        app.dependency_overrides.clear()
        empty_engine.dispose()
        _drop_database(admin_engine, empty_database)
        admin_engine.dispose()


def test_empty_postgres_bootstrap_roles_api_and_worker(tmp_path, monkeypatch):
    admin_url = _verified_admin_url()
    admin_engine = create_database_engine(admin_url)
    database_name = f"water_monitoring_bootstrap_{secrets.token_hex(4)}"
    _create_database(admin_engine, database_name)
    database_url = _database_url_for(admin_url, database_name)
    monkeypatch.setenv("DATABASE_URL", database_url)
    backend_root = Path(__file__).resolve().parents[1]
    alembic_config = Config(str(backend_root / "alembic.ini"))
    alembic_config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    engine = create_database_engine(database_url)

    api_role = f"wm_bootstrap_api_{secrets.token_hex(4)}"
    worker_role = f"wm_bootstrap_worker_{secrets.token_hex(4)}"
    api_password = secrets.token_hex(24)
    worker_password = secrets.token_hex(24)
    worker_engine = None
    backup_fixture = None
    try:
        with engine.connect() as connection:
            existing_tables = set(inspect(connection).get_table_names(schema="public"))
        if "alembic_version" not in existing_tables:
            assert not existing_tables, (
                "The bootstrap test database must be empty before its first migration"
            )

        command.upgrade(alembic_config, "head")
        command.upgrade(alembic_config, "head")

        expected_tables = {
            "devices",
            "readings",
            "raw_files",
            "uploaded_files",
            "uploaded_file_rows",
            "ingestion_outbox",
            "ingestion_checkpoints",
            "auth_login_attempts",
            "auth_login_rate_limits",
            "alembic_version",
        }
        with engine.connect() as connection:
            inspector = inspect(connection)
            assert expected_tables.issubset(
                set(inspector.get_table_names(schema="public"))
            )
            assert connection.execute(text(
                "SELECT version_num FROM public.alembic_version"
            )).scalar_one() == "20261217_04"
            assert connection.execute(text("""
                SELECT current_setting('server_version_num')::integer >= 170000
            """)).scalar_one()
            constraints = {
                item["name"]
                for item in inspector.get_unique_constraints("readings", schema="public")
            }
            assert "readings_source_timestamp" in constraints
            assert "raw_files_source_hash" in {
                item["name"]
                for item in inspector.get_unique_constraints("raw_files", schema="public")
            }
            assert {
                "readings_device_recorded_desc_idx",
                "readings_source_file_idx",
                "raw_files_status_received_idx",
                "ingestion_outbox_ready_idx",
            }.issubset({
                item["name"]
                for table in ("readings", "raw_files", "ingestion_outbox")
                for item in inspector.get_indexes(table, schema="public")
            })

        _clear_prior_bootstrap_fixtures(engine)
        _create_runtime_role(engine, api_role, api_password)
        _create_runtime_role(engine, worker_role, worker_password)
        with engine.begin() as connection:
            connection.exec_driver_sql(
                f"GRANT SELECT ON public.devices, public.readings, "
                f"public.uploaded_files, public.raw_files, "
                f"public.ingestion_outbox, "
                f"public.ingestion_worker_heartbeats TO {api_role}"
            )
        _create_worker_grants(engine, worker_role)

        api_settings = Settings(
            _env_file=None,
            api_database_url=_role_url_for_database(
                api_role, api_password, database_name
            ),
            service_token="bootstrap-test-token",
            python_scope_secret=secrets.token_hex(32),
            assertion_replay_database_url=database_url,
        )
        app.dependency_overrides[get_settings] = lambda: api_settings
        try:
            with TestClient(app) as client:
                assert client.get("/health/live").status_code == 200
                ready_response = client.get("/health/ready")
                assert ready_response.status_code == 200, ready_response.text
                headers = _signed_service_headers(
                    api_settings.service_token,
                    api_settings.python_scope_secret,
                    path="/api/v1/devices",
                )
                device_response = client.get("/api/v1/devices", headers=headers)
                assert device_response.status_code == 200, device_response.text
                files_headers = _signed_service_headers(
                    api_settings.service_token,
                    api_settings.python_scope_secret,
                    path="/api/v1/files",
                )
                assert client.get("/api/v1/files", headers=files_headers).status_code == 200
        finally:
            app.dependency_overrides.clear()

        worker_engine = create_database_engine(
            _role_url_for_database(worker_role, worker_password, database_name),
            principal="ingestion_worker",
        )
        validate_worker_role(worker_engine)
        marker = secrets.token_hex(4)
        filename = "test_bootstrap_synthetic.csv"
        csv_path = tmp_path / filename
        csv_bytes = (
            "device_id,timestamp,flow_rate,total_volume,status,flow_unit,volume_unit,"
            "pH,BOD,COD,TSS,parameter_device_status,parameter_sensor_health\n"
            f"BOOTSTRAP_{marker}_01,2026-12-16T00:00:00+00:00,1.25,10.5,U,L,m3,"
            "7.20,,not-numeric,4.0,online,good\n"
            f"BOOTSTRAP_{marker}_02,2026-12-16T00:01:00+00:00,2.50,20.0,U,L,m3,"
            "7.40,,not-numeric,4.5,online,good\n"
        ).encode("utf-8")
        csv_path.write_bytes(csv_bytes)
        digest = hashlib.sha256(csv_bytes).hexdigest()

        settings = Settings(
            _env_file=None,
            database_url=database_url,
            worker_database_url=_role_url_for_database(
                worker_role, worker_password, database_name
            ),
            incoming_dir=tmp_path / "incoming",
            processed_dir=tmp_path / "processed",
            failed_dir=tmp_path / "failed",
            log_dir=tmp_path / "logs",
            state_db=tmp_path / "worker.sqlite",
            raw_storage_dir=tmp_path / "archive",
            ingestion_queue_db=tmp_path / "queue.sqlite",
            ingestion_queue_backend="postgres",
            ingestion_environment_id="bootstrap-test",
            ingestion_chunk_size=5000,
            authorized_test_filename=filename,
            sensor_parameter_mappings=[
                SensorParameterMapping(
                    code="flow_rate", column="flow_rate",
                    unit="synthetic-flow-unit",
                    calibration_metadata={"calibration_id": "synthetic-only"},
                ),
                SensorParameterMapping(
                    code="total_volume", column="total_volume",
                    unit="synthetic-volume-unit",
                    calibration_metadata={"calibration_id": "synthetic-only"},
                ),
                SensorParameterMapping(
                    code="ph", column="pH", unit="synthetic-ph-unit",
                    calibration_metadata={"calibration_id": "synthetic-only"},
                ),
                SensorParameterMapping(
                    code="bod", column="BOD", unit="synthetic-bod-unit",
                ),
                SensorParameterMapping(
                    code="cod", column="COD", unit="synthetic-cod-unit",
                ),
                SensorParameterMapping(
                    code="tss", column="TSS", unit="synthetic-tss-unit",
                ),
                SensorParameterMapping(
                    code="device_status", column="parameter_device_status",
                ),
                SensorParameterMapping(
                    code="sensor_health", column="parameter_sensor_health",
                ),
            ],
        )
        storage = LocalRawStorage(settings.raw_storage_dir)
        archived = storage.archive(csv_path)
        queue = PostgresDurableQueue(worker_engine)
        message_id = queue.register(
            f"sha256:{digest}",
            {
                "archive_path": archived["archive_path"],
                "file_name": filename,
                "file_hash": digest,
                "size_bytes": len(csv_bytes),
            },
        )
        reader = UniversalFileReader(
            settings, worker_engine, logging.getLogger("bootstrap-test")
        )
        assert reader.process_next() is True
        assert storage.replay(archived["archive_path"]) == csv_bytes
        with worker_engine.connect() as connection:
            result = connection.execute(text("""
                SELECT device_id, flow_rate, total_volume
                FROM public.readings
                WHERE device_id LIKE :prefix
                ORDER BY device_id
            """), {"prefix": f"BOOTSTRAP_{marker}_%"}).all()
            file_status = connection.execute(text("""
                SELECT processing_status FROM public.raw_files
                WHERE source_type='test' AND file_hash=:digest
            """), {"digest": digest}).scalar_one()
            checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints
                WHERE file_hash=:digest
            """), {"digest": digest}).one()
            queue_state = connection.execute(text("""
                SELECT state FROM public.ingestion_outbox
                WHERE message_id=:message_id
            """), {"message_id": message_id}).scalar_one()
            parameter_values = connection.execute(text("""
                SELECT parameter.parameter_code, parameter.raw_value,
                       parameter.validated_numeric_value::text,
                       parameter.validated_text_value, parameter.unit,
                       parameter.quality_flag, parameter.calibration_metadata
                FROM public.reading_parameter_values AS parameter
                JOIN public.readings AS reading
                  ON reading.id=parameter.reading_id
                WHERE reading.raw_file_id=(
                    SELECT id FROM public.raw_files WHERE file_hash=:digest
                )
                ORDER BY reading.device_id, parameter.parameter_code
            """), {"digest": digest}).all()
        assert [(row[0], str(row[1]), str(row[2])) for row in result] == [
            (f"BOOTSTRAP_{marker}_01", "1.25", "10.5"),
            (f"BOOTSTRAP_{marker}_02", "2.50", "20.0"),
        ]
        assert file_status == "processed"
        assert checkpoint == (2, 2)
        assert queue_state == "done"
        assert queue.metrics()["done"] == 1
        assert len(parameter_values) == 16
        assert sum(row.quality_flag == "missing" for row in parameter_values) == 2
        assert sum(row.quality_flag == "invalid" for row in parameter_values) == 2
        assert all(
            row.calibration_metadata == {"calibration_id": "synthetic-only"}
            for row in parameter_values
            if row.parameter_code in {"flow_rate", "total_volume", "ph"}
        )
        backup_fixture = _create_backup_fixture(engine)
        _backup_restore_and_verify(
            engine,
            database_url,
            tmp_path,
            settings,
            storage,
            archived,
            message_id,
            digest,
            backup_fixture,
        )
    finally:
        app.dependency_overrides.clear()
        if worker_engine is not None:
            worker_engine.dispose()
        try:
            if backup_fixture is not None:
                _remove_backup_fixture(engine, backup_fixture)
            with engine.begin() as connection:
                roles = set(connection.execute(text("""
                    SELECT rolname FROM pg_roles
                    WHERE rolname IN (:api_role, :worker_role)
                """), {
                    "api_role": api_role,
                    "worker_role": worker_role,
                }).scalars())
                for role in roles:
                    connection.exec_driver_sql(f"DROP OWNED BY {role}")
                    connection.exec_driver_sql(f"DROP ROLE {role}")
        finally:
            engine.dispose()
            _drop_database(admin_engine, database_name)
            admin_engine.dispose()
