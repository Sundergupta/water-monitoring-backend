from __future__ import annotations

import os
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlsplit, urlunsplit
import uuid

import pytest
from sqlalchemy import inspect, text

from app.database import create_database_engine


DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(
    not DATABASE_URL,
    reason="DATABASE_URL must reference an isolated PostgreSQL 17 test database",
)


def _assert_isolated_database(database_url: str) -> None:
    parts = urlsplit(database_url)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.username != "wm_test"
        or parts.path.lstrip("/") not in {
            "water_monitoring_test",
            "water_monitoring_closure_test",
        }
    ):
        pytest.skip("Tenant integration test only runs on approved local PostgreSQL")


def _role_url(database_url: str, role: str, password: str) -> str:
    parts = urlsplit(database_url)
    return urlunsplit((
        parts.scheme,
        f"{role}:{quote(password, safe='')}@{parts.hostname}:{parts.port}",
        parts.path,
        parts.query,
        parts.fragment,
    ))


def test_tenant_rls_pool_context_and_replay_safe_aggregates():
    assert DATABASE_URL
    _assert_isolated_database(DATABASE_URL)
    admin_engine = create_database_engine(DATABASE_URL)
    suffix = secrets.token_hex(5)
    role = f"wm_tenant_{suffix}"
    password = secrets.token_urlsafe(24)
    organization_a = str(uuid.uuid4())
    organization_b = str(uuid.uuid4())
    site_a = str(uuid.uuid4())
    site_b = str(uuid.uuid4())
    device_a = f"SYNTHETIC_TENANT_A_{suffix}"
    device_b = f"SYNTHETIC_TENANT_B_{suffix}"
    parameter_code = f"synthetic_ph_{suffix}"
    reading_ids: list[int] = []

    try:
        with admin_engine.begin() as connection:
            revision = connection.execute(text(
                "SELECT version_num FROM public.alembic_version"
            )).scalar_one()
            assert revision == "20261217_04"

            connection.execute(text("""
                INSERT INTO public.organizations (id, name, slug)
                VALUES (:id, :name, :slug)
            """), [
                {"id": organization_a, "name": "Synthetic Industry A", "slug": f"syn-a-{suffix}"},
                {"id": organization_b, "name": "Synthetic Industry B", "slug": f"syn-b-{suffix}"},
            ])
            connection.execute(text("""
                INSERT INTO public.sites (id, organization_id, name, slug)
                VALUES (:id, :organization_id, :name, :slug)
            """), [
                {"id": site_a, "organization_id": organization_a, "name": "Synthetic Site A", "slug": f"site-a-{suffix}"},
                {"id": site_b, "organization_id": organization_b, "name": "Synthetic Site B", "slug": f"site-b-{suffix}"},
            ])
            connection.execute(text("""
                INSERT INTO public.devices
                    (device_id, device_name, organization_id, site_id)
                VALUES
                    (:device_a, 'Synthetic Device A', :org_a, :site_a),
                    (:device_b, 'Synthetic Device B', :org_b, :site_b)
            """), {
                "device_a": device_a,
                "device_b": device_b,
                "org_a": organization_a,
                "org_b": organization_b,
                "site_a": site_a,
                "site_b": site_b,
            })
            base_time = datetime.now(timezone.utc).replace(
                minute=0, second=0, microsecond=0
            ) + timedelta(hours=1)
            for device_id, source_row, flow, volume in [
                (device_a, 1, 2, 100),
                (device_a, 2, 4, 105),
                (device_a, 3, 6, 4),
                (device_b, 4, 100, 900),
            ]:
                reading_id = connection.execute(text("""
                    INSERT INTO public.readings
                        (device_id, recorded_at, flow_rate, total_volume, source_type,
                         source_row_number)
                    VALUES (:device_id, :recorded_at, :flow, :volume, 'test', :source_row)
                    RETURNING id
                """), {
                    "device_id": device_id,
                    "recorded_at": base_time + timedelta(minutes=source_row - 1),
                    "flow": flow,
                    "volume": volume,
                    "source_row": source_row,
                }).scalar_one()
                reading_ids.append(reading_id)

            connection.execute(text("""
                INSERT INTO public.monitoring_parameters (code, display_name, value_kind)
                VALUES (:code, 'Synthetic pH', 'numeric')
                ON CONFLICT (code) DO NOTHING
            """), {"code": parameter_code})
            connection.execute(text("""
                INSERT INTO public.reading_parameter_values
                    (reading_id, parameter_code, raw_value, validated_numeric_value,
                     unit, quality_flag)
                VALUES (:reading_id, :code, '7.1', 7.1, 'synthetic', 'valid')
            """), {"reading_id": reading_ids[0], "code": parameter_code})

            connection.execute(text("""
                INSERT INTO public.alert_rules
                    (id, organization_id, site_id, device_id, event_type, parameter_code,
                     comparison, threshold, enabled)
                VALUES (:id, :org, :site, :device, 'threshold_violation',
                        :parameter_code, 'gt', 9.0, false)
            """), {
                "id": str(uuid.uuid4()),
                "org": organization_a,
                "site": site_a,
                "device": device_a,
                "parameter_code": parameter_code,
            })

            refreshed = connection.execute(text("""
                SELECT public.refresh_reading_aggregates(
                    'hour', :from_time, :to_time
                )
            """), {
                "from_time": base_time,
                "to_time": base_time + timedelta(hours=1),
            }).scalar_one()
            assert refreshed == 2
            aggregate = connection.execute(text("""
                SELECT reading_count, flow_avg, first_total_volume, last_total_volume
                FROM public.reading_aggregates
                WHERE organization_id=:org AND device_id=:device AND grain='hour'
            """), {"org": organization_a, "device": device_a}).one()
            assert aggregate.reading_count == 3
            assert float(aggregate.flow_avg) == pytest.approx(4.0)
            assert float(aggregate.first_total_volume) == pytest.approx(100.0)
            assert float(aggregate.last_total_volume) == pytest.approx(4.0)

            connection.execute(text("""
                INSERT INTO public.readings
                    (device_id, recorded_at, flow_rate, total_volume, source_type,
                     source_row_number)
                VALUES (:device, :recorded_at, 8, 8, 'test', 5)
                RETURNING id
            """), {
                "device": device_a,
                "recorded_at": base_time + timedelta(minutes=3, seconds=30),
            })
            refreshed_again = connection.execute(text("""
                SELECT public.refresh_reading_aggregates(
                    'hour', :from_time, :to_time
                )
            """), {
                "from_time": base_time,
                "to_time": base_time + timedelta(hours=1),
            }).scalar_one()
            assert refreshed_again == 2
            repeated = connection.execute(text("""
                SELECT reading_count, flow_avg, last_total_volume
                FROM public.reading_aggregates
                WHERE organization_id=:org AND device_id=:device AND grain='hour'
            """), {"org": organization_a, "device": device_a}).one()
            assert repeated.reading_count == 4
            assert float(repeated.flow_avg) == pytest.approx(5.0)
            assert float(repeated.last_total_volume) == pytest.approx(8.0)

            connection.exec_driver_sql(
                f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                f"NOINHERIT PASSWORD '{password}'"
            )
            connection.exec_driver_sql(f"GRANT USAGE ON SCHEMA public TO {role}")
            connection.exec_driver_sql(
                f"GRANT SELECT ON public.devices, public.readings, "
                f"public.reading_parameter_values, public.alert_rules TO {role}"
            )

        tenant_engine = create_database_engine(
            _role_url(DATABASE_URL, role, password),
        )
        try:
            with tenant_engine.begin() as connection:
                connection.execute(text("""
                    SELECT set_config('app.user_role', 'viewer', true),
                           set_config('app.organization_id', :org, true),
                           set_config('app.site_id', :site, true)
                """), {"org": organization_a, "site": site_a})
                assert connection.execute(text(
                    "SELECT device_id FROM public.devices ORDER BY device_id"
                )).scalars().all() == [device_a]
                assert connection.execute(text(
                    "SELECT count(*) FROM public.readings"
                )).scalar_one() == 4
                assert connection.execute(text(
                    "SELECT count(*) FROM public.reading_parameter_values"
                )).scalar_one() == 1

            with tenant_engine.begin() as connection:
                assert connection.execute(text(
                    "SELECT count(*) FROM public.devices"
                )).scalar_one() == 0
                connection.execute(text("""
                    SELECT set_config('app.user_role', 'viewer', true),
                           set_config('app.organization_id', :org, true),
                           set_config('app.site_id', :site, true)
                """), {"org": organization_b, "site": site_b})
                assert connection.execute(text(
                    "SELECT device_id FROM public.devices"
                )).scalars().all() == [device_b]

            index_names = {
                item["name"] for item in inspect(admin_engine)
                .get_indexes("readings", schema="public")
            }
            assert "readings_tenant_device_time_idx" in index_names
        finally:
            tenant_engine.dispose()
    finally:
        with admin_engine.begin() as connection:
            connection.execute(text(
                "DELETE FROM public.reading_parameter_values WHERE reading_id IN "
                "(SELECT id FROM public.readings WHERE device_id IN (:a, :b))"
            ), {"a": device_a, "b": device_b})
            connection.execute(text(
                "DELETE FROM public.reading_aggregates WHERE device_id IN (:a, :b)"
            ), {"a": device_a, "b": device_b})
            connection.execute(text(
                "DELETE FROM public.readings WHERE device_id IN (:a, :b)"
            ), {"a": device_a, "b": device_b})
            connection.execute(text(
                "DELETE FROM public.alert_rules WHERE device_id IN (:a, :b)"
            ), {"a": device_a, "b": device_b})
            connection.execute(text(
                "DELETE FROM public.monitoring_parameters WHERE code=:code"
            ), {"code": parameter_code})
            connection.execute(text(
                "DELETE FROM public.devices WHERE device_id IN (:a, :b)"
            ), {"a": device_a, "b": device_b})
            connection.execute(text(
                "DELETE FROM public.sites WHERE id IN (:a, :b)"
            ), {"a": site_a, "b": site_b})
            connection.execute(text(
                "DELETE FROM public.organizations WHERE id IN (:a, :b)"
            ), {"a": organization_a, "b": organization_b})
            role_exists = connection.execute(text(
                "SELECT 1 FROM pg_roles WHERE rolname=:role"
            ), {"role": role}).scalar_one_or_none()
            if role_exists:
                connection.exec_driver_sql(f"DROP OWNED BY {role}")
                connection.exec_driver_sql(f"DROP ROLE {role}")
        admin_engine.dispose()
