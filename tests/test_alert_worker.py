import json
import os
import secrets
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL

from app.database import create_database_engine
from app.workers.alert_evaluator import evaluate_alert_rules
from scripts.run_alert_evaluator import validate_alert_worker_role


def _isolated_database_url() -> str:
    value = os.environ.get("DATABASE_URL", "")
    parts = urlsplit(value)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.path.lstrip("/") not in {
            "water_monitoring_test",
            "water_monitoring_closure_test",
        }
        or parts.username != "wm_test"
    ):
        pytest.skip("DATABASE_URL must identify the isolated PostgreSQL test database")
    return value


def test_alert_evaluator_deduplicates_and_resolves_synthetic_threshold():
    engine = create_database_engine(_isolated_database_url(), principal="trusted_service")
    organization_id = uuid.uuid4()
    site_id = uuid.uuid4()
    device_id = f"SYNTH_ALERT_{uuid.uuid4().hex[:8]}"
    rule_id = uuid.uuid4()
    parameter_code = f"test_alert_sensor_{uuid.uuid4().hex[:8]}"
    try:
        with engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO public.organizations (id, name, slug)
                VALUES (:id, 'Synthetic alert industry', :slug)
            """), {"id": organization_id, "slug": f"synthetic-alert-{organization_id}"})
            connection.execute(text("""
                INSERT INTO public.sites (id, organization_id, name, slug)
                VALUES (:id, :organization_id, 'Synthetic alert site', :slug)
            """), {"id": site_id, "organization_id": organization_id,
                  "slug": f"synthetic-alert-site-{site_id}"})
            connection.execute(text("""
                INSERT INTO public.devices
                    (device_id, device_name, organization_id, site_id)
                VALUES (:device_id, :device_id, :organization_id, :site_id)
            """), {"device_id": device_id, "organization_id": organization_id,
                  "site_id": site_id})
            connection.execute(text("""
                INSERT INTO public.monitoring_parameters
                    (code, display_name, value_kind)
                VALUES (:code, 'Synthetic alert sensor', 'numeric')
            """), {"code": parameter_code})
            reading_id = connection.execute(text("""
                INSERT INTO public.readings
                    (device_id, recorded_at, source_type)
                VALUES (:device_id, clock_timestamp(), 'test')
                RETURNING id
            """), {"device_id": device_id}).scalar_one()
            connection.execute(text("""
                INSERT INTO public.reading_parameter_values
                    (reading_id, parameter_code, raw_value,
                     validated_numeric_value, quality_flag)
                VALUES (:reading_id, :code, '12', 12, 'valid')
            """), {"reading_id": reading_id, "code": parameter_code})
            connection.execute(text("""
                INSERT INTO public.alert_rules
                    (id, organization_id, site_id, device_id, event_type,
                     parameter_code, comparison, threshold, enabled,
                     evaluation_interval_seconds, cooldown_seconds,
                     hysteresis, severity)
                VALUES (:id, :organization_id, :site_id, :device_id,
                        'threshold_violation', :code, 'gt', 10, true,
                        300, 900, 2, 'warning')
            """), {
                "id": rule_id,
                "organization_id": organization_id,
                "site_id": site_id,
                "device_id": device_id,
                "code": parameter_code,
            })

        assert evaluate_alert_rules(engine, f"test-{uuid.uuid4()}") >= 1
        with engine.connect() as connection:
            alert_count = connection.execute(text("""
                SELECT count(*) FROM public.alerts
                WHERE organization_id=:organization_id
                  AND device_id=:device_id
                  AND state='open'
            """), {"organization_id": organization_id, "device_id": device_id}).scalar_one()
            assert alert_count == 1

        with engine.begin() as connection:
            connection.execute(text("""
                UPDATE public.alert_rule_evaluation_state
                SET last_evaluated_at=clock_timestamp() - INTERVAL '10 minutes'
                WHERE rule_id=:rule_id
            """), {"rule_id": rule_id})
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = list(workers.map(
                lambda _: evaluate_alert_rules(engine, f"test-{uuid.uuid4()}"),
                range(2),
            ))
        assert sum(results) == 1
        with engine.connect() as connection:
            alert_count = connection.execute(text("""
                SELECT count(*) FROM public.alerts
                WHERE organization_id=:organization_id
                  AND device_id=:device_id
                  AND state='open'
            """), {"organization_id": organization_id, "device_id": device_id}).scalar_one()
            assert alert_count == 1

        with engine.begin() as connection:
            connection.execute(text("""
                UPDATE public.reading_parameter_values
                SET validated_numeric_value=9
                WHERE parameter_code=:code
            """), {"code": parameter_code})
            connection.execute(text("""
                UPDATE public.alert_rule_evaluation_state
                SET last_evaluated_at=clock_timestamp() - INTERVAL '10 minutes'
                WHERE rule_id=:rule_id
            """), {"rule_id": rule_id})
        evaluate_alert_rules(engine, f"test-{uuid.uuid4()}")
        with engine.connect() as connection:
            state = connection.execute(text("""
                SELECT state FROM public.alerts
                WHERE organization_id=:organization_id
                  AND device_id=:device_id
            """), {"organization_id": organization_id, "device_id": device_id}).scalar_one()
            assert state == "open"

        with engine.begin() as connection:
            connection.execute(text("""
                UPDATE public.reading_parameter_values
                SET validated_numeric_value=7
                WHERE parameter_code=:code
            """), {"code": parameter_code})
            connection.execute(text("""
                UPDATE public.alert_rule_evaluation_state
                SET last_evaluated_at=clock_timestamp() - INTERVAL '10 minutes'
                WHERE rule_id=:rule_id
            """), {"rule_id": rule_id})
        evaluate_alert_rules(engine, f"test-{uuid.uuid4()}")
        with engine.connect() as connection:
            state = connection.execute(text("""
                SELECT state FROM public.alerts
                WHERE organization_id=:organization_id
                  AND device_id=:device_id
            """), {"organization_id": organization_id, "device_id": device_id}).scalar_one()
            assert state == "resolved"
    finally:
        with engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.alert_rule_evaluation_state
                WHERE rule_id=:rule_id
            """), {"rule_id": rule_id})
            connection.execute(text("""
                DELETE FROM public.alert_events
                WHERE organization_id=:organization_id
            """), {"organization_id": organization_id})
            connection.execute(text("""
                DELETE FROM public.alerts
                WHERE organization_id=:organization_id
            """), {"organization_id": organization_id})
            connection.execute(text("""
                DELETE FROM public.alert_rules
                WHERE organization_id=:organization_id
            """), {"organization_id": organization_id})
            connection.execute(text("""
                DELETE FROM public.reading_parameter_values
                WHERE reading_id IN (
                    SELECT id FROM public.readings
                    WHERE device_id=:device_id
                )
            """), {"device_id": device_id})
            connection.execute(text("""
                DELETE FROM public.readings
                WHERE device_id=:device_id
            """), {"device_id": device_id})
            connection.execute(text("""
                DELETE FROM public.devices
                WHERE device_id=:device_id
            """), {"device_id": device_id})
            connection.execute(text("""
                DELETE FROM public.monitoring_parameters
                WHERE code=:code
            """), {"code": parameter_code})
            connection.execute(text("""
                DELETE FROM public.sites
                WHERE id=:site_id
            """), {"site_id": site_id})
            connection.execute(text("""
                DELETE FROM public.organizations
                WHERE id=:organization_id
            """), {"organization_id": organization_id})
        engine.dispose()


def test_alert_worker_crash_restart_preserves_queue_alert_state():
    database_url = _isolated_database_url()
    admin_engine = create_database_engine(database_url, principal="trusted_service")
    suffix = secrets.token_hex(5)
    organization_id = uuid.uuid4()
    site_id = uuid.uuid4()
    rule_id = uuid.uuid4()
    device_id = f"SYNTH_RESTART_{suffix}"
    parameter_code = f"synthetic_restart_value_{suffix}"
    role = f"wm_alert_test_{suffix}"
    password = secrets.token_urlsafe(24)
    processes: list[subprocess.Popen] = []
    worker_engine = None
    role_created = False
    worker_ids: set[str] = set()

    try:
        with admin_engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO public.organizations (id, name, slug)
                VALUES (:id, 'Synthetic restart industry', :slug)
            """), {"id": organization_id, "slug": f"synthetic-restart-{suffix}"})
            connection.execute(text("""
                INSERT INTO public.sites (id, organization_id, name, slug)
                VALUES (:id, :organization_id, 'Synthetic restart site', :slug)
            """), {
                "id": site_id,
                "organization_id": organization_id,
                "slug": f"synthetic-restart-site-{suffix}",
            })
            connection.execute(text("""
                INSERT INTO public.devices
                    (device_id, device_name, organization_id, site_id)
                VALUES (:device_id, :device_id, :organization_id, :site_id)
            """), {
                "device_id": device_id,
                "organization_id": organization_id,
                "site_id": site_id,
            })
            connection.execute(text("""
                INSERT INTO public.monitoring_parameters
                    (code, display_name, value_kind)
                VALUES (:code, 'Synthetic restart value', 'numeric')
            """), {"code": parameter_code})
            reading_id = connection.execute(text("""
                INSERT INTO public.readings (device_id, recorded_at, source_type)
                VALUES (:device_id, clock_timestamp(), 'test')
                RETURNING id
            """), {"device_id": device_id}).scalar_one()
            connection.execute(text("""
                INSERT INTO public.reading_parameter_values
                    (reading_id, parameter_code, raw_value,
                     validated_numeric_value, quality_flag)
                VALUES (:reading_id, :code, '1', 1, 'valid')
            """), {"reading_id": reading_id, "code": parameter_code})
            connection.execute(text("""
                INSERT INTO public.alert_rules
                    (id, organization_id, site_id, device_id, event_type,
                     parameter_code, comparison, threshold, enabled,
                     evaluation_interval_seconds, cooldown_seconds,
                     hysteresis, severity)
                VALUES (:id, :organization_id, :site_id, :device_id,
                        'threshold_violation', :parameter_code, 'gt', 0,
                        true, 1, 0, 0, 'warning')
            """), {
                "id": rule_id,
                "organization_id": organization_id,
                "site_id": site_id,
                "device_id": device_id,
                "parameter_code": parameter_code,
            })
            connection.exec_driver_sql(
                f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB "
                f"NOCREATEROLE NOINHERIT PASSWORD '{password}'"
            )
            role_created = True
            database_name = urlsplit(database_url).path.lstrip("/")
            connection.exec_driver_sql(
                f"GRANT CONNECT ON DATABASE {database_name} TO {role}"
            )
            connection.exec_driver_sql(f"GRANT USAGE ON SCHEMA public TO {role}")
            for grant in (
                "GRANT SELECT (id, active) ON public.organizations TO {role}",
                "GRANT SELECT (device_id, organization_id, site_id) "
                "ON public.devices TO {role}",
                "GRANT SELECT ON public.alert_rules TO {role}",
                "GRANT SELECT (id, device_id, recorded_at, organization_id, site_id) "
                "ON public.readings TO {role}",
                "GRANT SELECT (reading_id, parameter_code, raw_value, "
                "validated_numeric_value, validated_text_value, quality_flag) "
                "ON public.reading_parameter_values TO {role}",
                "GRANT SELECT (organization_id, site_id, processing_status, received_at) "
                "ON public.raw_files TO {role}",
                "GRANT SELECT (state, last_seen_at) "
                "ON public.ingestion_worker_heartbeats TO {role}",
                "GRANT SELECT, INSERT, UPDATE ON public.alerts, "
                "public.alert_rule_evaluation_state, "
                "public.alert_evaluator_heartbeats TO {role}",
                "GRANT INSERT (alert_id, organization_id, site_id, "
                "actor_user_id, action, details) ON public.alert_events TO {role}",
                "GRANT USAGE ON SEQUENCE public.alert_events_id_seq TO {role}",
            ):
                connection.exec_driver_sql(grant.format(role=role))

        worker_url = URL.create(
            "postgresql+psycopg",
            username=role,
            password=password,
            host="127.0.0.1",
            port=55432,
            database=database_name,
            query={"sslmode": "disable"},
        ).render_as_string(hide_password=False)
        worker_engine = create_database_engine(
            worker_url,
            principal="alert_evaluator",
        )
        validate_alert_worker_role(worker_engine)
        with worker_engine.connect() as connection:
            assert connection.execute(text("""
                SELECT has_table_privilege(current_user,
                           'public.ingestion_outbox', 'SELECT'),
                       has_any_column_privilege(current_user,
                           'public.readings', 'SELECT'),
                       has_table_privilege(current_user,
                           'public.readings', 'INSERT')
            """)).one() == (False, True, False)
        worker_engine.dispose()
        worker_engine = None

        backend_root = Path(__file__).resolve().parents[1]
        child_environment = os.environ.copy()
        child_environment.update({
            "ALERT_DATABASE_URL": worker_url,
            "DATABASE_URL": "",
            "WORKER_DATABASE_URL": "",
            "API_DATABASE_URL": "",
            "AUTH_DATABASE_URL": "",
            "ASSERTION_REPLAY_DATABASE_URL": "",
            "PYTHONPATH": str(backend_root),
        })

        def start_worker() -> subprocess.Popen:
            process = subprocess.Popen(
                [
                    sys.executable,
                    str(backend_root / "scripts" / "run_alert_evaluator.py"),
                    "--interval-seconds",
                    "1",
                ],
                cwd=backend_root,
                env=child_environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            processes.append(process)
            return process

        def wait_for(predicate, process: subprocess.Popen, timeout: float = 15) -> None:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    output = process.stdout.read() if process.stdout else ""
                    raise AssertionError(
                        f"Alert worker exited unexpectedly ({process.returncode}): {output[-4000:]}"
                    )
                if predicate():
                    return
                time.sleep(0.1)
            output = process.stdout.read() if process.stdout else ""
            raise AssertionError(
                f"Alert worker did not reach expected state "
                f"(exit={process.poll()}): {output[-4000:]}"
            )

        def collect_worker_ids(process: subprocess.Popen) -> None:
            output = process.stdout.read() if process.stdout else ""
            for line in output.splitlines():
                try:
                    worker_id = json.loads(line).get("worker_id")
                except json.JSONDecodeError:
                    continue
                if isinstance(worker_id, str):
                    worker_ids.add(worker_id)

        first_process = start_worker()

        def first_alert_created() -> bool:
            with admin_engine.connect() as connection:
                return connection.execute(text("""
                    SELECT EXISTS (
                        SELECT 1 FROM public.alerts
                        WHERE organization_id=:organization_id
                          AND rule_id=:rule_id AND state='open'
                    )
                """), {
                    "organization_id": organization_id,
                    "rule_id": rule_id,
                }).scalar_one()

        wait_for(first_alert_created, first_process)
        with admin_engine.connect() as connection:
            first_state = connection.execute(text("""
                SELECT last_evaluated_at, condition_active
                FROM public.alert_rule_evaluation_state
                WHERE rule_id=:rule_id AND evaluation_key=:device_id
            """), {"rule_id": rule_id, "device_id": device_id}).one()
            first_events = connection.execute(text("""
                SELECT count(*) FROM public.alert_events
                WHERE organization_id=:organization_id AND action='created'
            """), {"organization_id": organization_id}).scalar_one()
        assert first_state.condition_active is True
        assert first_events == 1

        first_process.kill()
        first_process.wait(timeout=10)
        collect_worker_ids(first_process)
        assert first_process.returncode is not None
        restart_at = time.time()
        second_process = start_worker()

        def state_recovered() -> bool:
            with admin_engine.connect() as connection:
                latest = connection.execute(text("""
                    SELECT last_evaluated_at, condition_active
                    FROM public.alert_rule_evaluation_state
                    WHERE rule_id=:rule_id AND evaluation_key=:device_id
                """), {"rule_id": rule_id, "device_id": device_id}).one_or_none()
                heartbeat = connection.execute(text("""
                    SELECT count(*) FROM public.alert_evaluator_heartbeats
                    WHERE last_seen_at >= to_timestamp(:started_at)
                      AND state='running'
                """), {"started_at": restart_at}).scalar_one()
                event_count = connection.execute(text("""
                    SELECT count(*) FROM public.alert_events
                    WHERE organization_id=:organization_id AND action='created'
                """), {"organization_id": organization_id}).scalar_one()
            return bool(
                latest
                and latest.condition_active
                and latest.last_evaluated_at.timestamp() > first_state.last_evaluated_at.timestamp()
                and heartbeat > 0
                and event_count == 1
            )

        wait_for(state_recovered, second_process)
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
            collect_worker_ids(process)
        if worker_engine is not None:
            worker_engine.dispose()
        with admin_engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.alert_rule_evaluation_state WHERE rule_id=:rule_id
            """), {"rule_id": rule_id})
            connection.execute(text("""
                DELETE FROM public.alert_events WHERE organization_id=:organization_id
            """), {"organization_id": organization_id})
            connection.execute(text("""
                DELETE FROM public.alerts WHERE organization_id=:organization_id
            """), {"organization_id": organization_id})
            connection.execute(text("""
                DELETE FROM public.alert_rules WHERE id=:rule_id
            """), {"rule_id": rule_id})
            connection.execute(text("""
                DELETE FROM public.reading_parameter_values
                WHERE reading_id IN (
                    SELECT id FROM public.readings WHERE device_id=:device_id
                )
            """), {"device_id": device_id})
            connection.execute(text("""
                DELETE FROM public.readings WHERE device_id=:device_id
            """), {"device_id": device_id})
            connection.execute(text("""
                DELETE FROM public.devices WHERE device_id=:device_id
            """), {"device_id": device_id})
            connection.execute(text("""
                DELETE FROM public.monitoring_parameters WHERE code=:code
            """), {"code": parameter_code})
            for worker_id in worker_ids:
                connection.execute(text("""
                    DELETE FROM public.alert_evaluator_heartbeats
                    WHERE worker_id=:worker_id
                """), {"worker_id": worker_id})
            connection.execute(text("""
                DELETE FROM public.sites WHERE id=:site_id
            """), {"site_id": site_id})
            connection.execute(text("""
                DELETE FROM public.organizations WHERE id=:organization_id
            """), {"organization_id": organization_id})
            if role_created:
                connection.exec_driver_sql(f"DROP OWNED BY {role}")
                connection.exec_driver_sql(f"DROP ROLE {role}")
        admin_engine.dispose()
