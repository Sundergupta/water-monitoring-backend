import os
import secrets
import hashlib
import hmac
import time
import uuid
import asyncio
from fastapi.testclient import TestClient
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit
from starlette.requests import Request

import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute
import certifi
from sqlalchemy import text
from sqlalchemy.engine import URL

from app.config import Settings
from app.database import create_database_engine
from app.main import _validate_api_role, app
from app.config import get_settings
from app.security.auth import (
    _consume_assertion_nonce,
    dispose_assertion_replay_engines,
    require_service_token,
)


def _isolated_database_url(name: str = "DATABASE_URL") -> str:
    value = os.environ.get(name, "")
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
        pytest.skip(f"{name} must identify the dedicated local PostgreSQL test database")
    return value


def _signed_service_headers(
    token: str,
    secret: str,
    role: str = "super_admin",
    timestamp: str | None = None,
    nonce: str | None = None,
    path: str = "/api/v1/devices",
    query: str = "",
    method: str = "GET",
    body: bytes = b"",
) -> dict[str, str]:
    from hashlib import sha256

    timestamp = timestamp or str(int(time.time()))
    nonce = nonce or str(uuid.uuid4())
    user_id = "00000000-0000-4000-8000-000000000001"
    session_id = "00000000-0000-4000-8000-000000000002"
    query_hash = sha256(query.encode()).hexdigest()
    content_hash = sha256(body).hexdigest()
    payload = (
        f"{timestamp}.{role}.{user_id}.{session_id}.{nonce}.{method.upper()}."
        f"{path}.{query_hash}.{content_hash}"
    ).encode()
    signature = hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()
    return {
        "X-Service-Token": token,
        "X-WM-Scope-Role": role,
        "X-WM-Scope-User": user_id,
        "X-WM-Scope-Session": session_id,
        "X-WM-Scope-Timestamp": timestamp,
        "X-WM-Scope-Nonce": nonce,
        "X-WM-Scope-Query-SHA256": query_hash,
        "X-WM-Scope-Content-SHA256": content_hash,
        "X-WM-Scope-Signature": signature,
    }


def _canonical_query(params: dict[str, str] | None = None) -> str:
    return "&".join(
        f"{quote(key, safe='-_.~')}={quote(value, safe='-_.~')}"
        for key, value in sorted((params or {}).items())
    )


def test_python_api_protects_business_routes_when_token_is_missing():
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        database_url="sqlite:///unused.sqlite",
        service_token="",
    )
    try:
        response = TestClient(app).get("/api/v1/devices")
        assert response.status_code == 503
    finally:
        app.dependency_overrides.clear()


def test_python_api_rejects_service_token_without_signed_super_admin_scope():
    scope_secret = "isolated-python-api-scope-secret"
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        service_token="unit-test-token",
        python_scope_secret=scope_secret,
    )
    try:
        client = TestClient(app)
        assert client.get(
            "/api/v1/devices",
            headers={"X-Service-Token": "unit-test-token"},
        ).status_code == 401
        for role in ("industry_admin", "operator", "viewer"):
            assert client.get(
                "/api/v1/devices",
                headers=_signed_service_headers(
                    "unit-test-token",
                    scope_secret,
                    role=role,
                ),
            ).status_code == 401
        expired = _signed_service_headers(
            "unit-test-token",
            scope_secret,
            timestamp="0000000000",
        )
        assert client.get("/api/v1/devices", headers=expired).status_code == 401
        tampered = _signed_service_headers("unit-test-token", scope_secret)
        tampered["X-WM-Scope-User"] = "00000000-0000-4000-8000-000000000003"
        assert client.get("/api/v1/devices", headers=tampered).status_code == 401
    finally:
        app.dependency_overrides.clear()


def test_assertion_nonce_replay_is_atomic_and_expiration_is_enforced():
    database_url = _isolated_database_url()
    settings = Settings(
        _env_file=None,
        assertion_replay_database_url=database_url,
    )
    nonce = str(uuid.uuid4())
    _consume_assertion_nonce(settings, nonce)
    dispose_assertion_replay_engines()
    with pytest.raises(HTTPException) as replay:
        _consume_assertion_nonce(settings, nonce)
    assert replay.value.status_code == 401
    dispose_assertion_replay_engines()


def test_assertion_nonce_replay_rejects_concurrent_consumption():
    database_url = _isolated_database_url()
    settings = Settings(
        _env_file=None,
        assertion_replay_database_url=database_url,
    )
    nonce = str(uuid.uuid4())

    def consume() -> int:
        try:
            _consume_assertion_nonce(settings, nonce)
            return 200
        except HTTPException as error:
            return error.status_code

    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _: consume(), range(8)))
    assert sorted(results).count(200) == 1
    assert all(status in {200, 401} for status in results)
    dispose_assertion_replay_engines()


def test_expired_replay_records_are_cleaned():
    database_url = _isolated_database_url()
    settings = Settings(_env_file=None, assertion_replay_database_url=database_url)
    nonce = str(uuid.uuid4())
    engine = create_database_engine(database_url)
    try:
        with engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO public.internal_assertion_nonces
                    (nonce, consumed_at, expires_at)
                VALUES (CAST(:nonce AS uuid),
                        clock_timestamp() - INTERVAL '101 years',
                        clock_timestamp() - INTERVAL '100 years')
            """), {"nonce": nonce})
        _consume_assertion_nonce(settings, nonce)
        with engine.connect() as connection:
            row = connection.execute(text("""
                SELECT consumed_at, expires_at
                FROM public.internal_assertion_nonces
                WHERE nonce=CAST(:nonce AS uuid)
            """), {"nonce": nonce}).one()
        retention = (row.expires_at - row.consumed_at).total_seconds()
        assert 59 <= retention <= 61
    finally:
        dispose_assertion_replay_engines()
        with engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.internal_assertion_nonces
                WHERE nonce=CAST(:nonce AS uuid)
            """), {"nonce": nonce})
        engine.dispose()


def test_signed_assertion_binds_method_path_query_and_body():
    database_url = _isolated_database_url()
    settings = Settings(
        _env_file=None,
        service_token="unit-test-token",
        python_scope_secret="isolated-python-api-scope-secret",
        assertion_replay_database_url=database_url,
    )

    def invoke(
        headers: dict[str, str],
        *,
        method: str = "GET",
        path: str = "/api/v1/devices",
        query: bytes = b"",
        body: bytes = b"",
    ) -> None:
        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        request = Request({
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": query,
            "headers": [
                (key.lower().encode(), value.encode())
                for key, value in headers.items()
            ],
            "client": ("127.0.0.1", 12345),
            "server": ("127.0.0.1", 55432),
        }, receive)
        asyncio.run(require_service_token(
            request,
            x_service_token="unit-test-token",
            settings=settings,
        ))

    body = b'{"synthetic":true}'
    query = "a=hello%20world"
    valid = _signed_service_headers(
        "unit-test-token",
        settings.python_scope_secret,
        path="/api/v1/devices",
        query=query,
        body=body,
    )
    invoke(
        valid,
        query=b"a=hello%20world",
        body=body,
    )

    for changed in (
        {"method": "POST", "path": "/api/v1/devices",
         "query": b"a=hello%20world", "body": body},
        {"method": "GET", "path": "/api/v1/alarms",
         "query": b"a=hello%20world", "body": body},
        {"method": "GET", "path": "/api/v1/devices",
         "query": b"a=changed", "body": body},
        {"method": "GET", "path": "/api/v1/devices",
         "query": b"a=hello%20world", "body": b'{"synthetic":false}'},
    ):
        with pytest.raises(HTTPException) as error:
            invoke(valid, **changed)
        assert error.value.status_code == 401
    dispose_assertion_replay_engines()


def test_replay_database_is_required_and_fails_closed(monkeypatch):
    monkeypatch.delenv("ASSERTION_REPLAY_DATABASE_URL", raising=False)
    settings = Settings(
        _env_file=None,
        service_token="unit-test-token",
        python_scope_secret="isolated-python-api-scope-secret",
    )
    nonce = str(uuid.uuid4())

    async def invoke():
        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        request = Request({
            "type": "http", "asgi": {"version": "3.0"},
            "http_version": "1.1", "method": "GET", "scheme": "http",
            "path": "/api/v1/devices", "raw_path": b"/api/v1/devices",
            "query_string": b"", "headers": [],
            "client": ("127.0.0.1", 12345), "server": ("127.0.0.1", 55432),
        }, receive)
        headers = _signed_service_headers(
            "unit-test-token",
            settings.python_scope_secret,
            nonce=nonce,
        )
        request.scope["headers"] = [
            (key.lower().encode(), value.encode())
            for key, value in headers.items()
        ]
        await require_service_token(
            request,
            x_service_token="unit-test-token",
            settings=settings,
        )

    with pytest.raises(HTTPException) as error:
        asyncio.run(invoke())
    assert error.value.status_code == 503


def test_replay_table_capacity_fails_closed(monkeypatch):
    import app.security.auth as assertion_auth

    database_url = _isolated_database_url()
    engine = create_database_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("""
            DELETE FROM public.internal_assertion_nonces
            WHERE expires_at <= clock_timestamp()
        """))
        row_count = connection.execute(text(
            "SELECT count(*) FROM public.internal_assertion_nonces"
        )).scalar_one()
    monkeypatch.setattr(
        assertion_auth,
        "ASSERTION_REPLAY_MAX_RECORDS",
        int(row_count) + 1,
    )
    settings = Settings(_env_file=None, assertion_replay_database_url=database_url)
    nonce = str(uuid.uuid4())
    try:
        _consume_assertion_nonce(settings, nonce)
        with pytest.raises(HTTPException) as error:
            _consume_assertion_nonce(settings, str(uuid.uuid4()))
        assert error.value.status_code == 503
    finally:
        dispose_assertion_replay_engines()
        with engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.internal_assertion_nonces
                WHERE nonce=CAST(:nonce AS uuid)
            """), {"nonce": nonce})
        engine.dispose()


def test_dedicated_replay_database_role_is_least_privilege():
    database_url = _isolated_database_url()
    parts = urlsplit(database_url)
    marker = secrets.token_hex(4)
    group_role = f"wm_replay_group_{marker}"
    login_role = f"wm_replay_login_{marker}"
    password = secrets.token_urlsafe(32)
    admin_engine = create_database_engine(database_url)
    replay_engine = None
    replay_url = URL.create(
        "postgresql+psycopg",
        username=login_role,
        password=password,
        host="127.0.0.1",
        port=55432,
        database=parts.path.lstrip("/"),
        query={"sslmode": "disable"},
    ).render_as_string(hide_password=False)
    nonce = str(uuid.uuid4())
    try:
        with admin_engine.begin() as connection:
            connection.exec_driver_sql(
                f"CREATE ROLE {group_role} NOLOGIN NOSUPERUSER NOCREATEDB "
                "NOCREATEROLE NOINHERIT"
            )
            connection.exec_driver_sql(
                f"CREATE ROLE {login_role} LOGIN NOSUPERUSER NOCREATEDB "
                f"NOCREATEROLE INHERIT PASSWORD '{password}'"
            )
            connection.exec_driver_sql(
                f'GRANT CONNECT ON DATABASE "{parts.path.lstrip("/")}" TO {login_role}'
            )
            connection.exec_driver_sql(
                f"GRANT USAGE ON SCHEMA public TO {group_role}"
            )
            connection.exec_driver_sql(
                f"GRANT SELECT (nonce, expires_at), INSERT (nonce, expires_at), "
                f"DELETE ON public.internal_assertion_nonces TO {group_role}"
            )
            connection.exec_driver_sql(
                f"GRANT {group_role} TO {login_role}"
            )
        replay_engine = create_database_engine(replay_url)
        with replay_engine.connect() as connection:
            permissions = connection.execute(text("""
                SELECT current_user,
                       has_database_privilege(current_user, current_database(), 'CONNECT'),
                       has_schema_privilege(current_user, 'public', 'USAGE'),
                       has_column_privilege(current_user,
                           'public.internal_assertion_nonces', 'nonce', 'SELECT'),
                       has_column_privilege(current_user,
                           'public.internal_assertion_nonces', 'expires_at', 'SELECT'),
                       has_column_privilege(current_user,
                           'public.internal_assertion_nonces', 'nonce', 'INSERT'),
                       has_table_privilege(current_user,
                           'public.internal_assertion_nonces', 'DELETE'),
                       has_table_privilege(current_user,
                           'public.internal_assertion_nonces', 'UPDATE'),
                       has_table_privilege(current_user,
                           'public.internal_assertion_nonces', 'TRUNCATE'),
                       (SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication
                        FROM pg_roles WHERE rolname=current_user)
            """)).one()
        assert permissions[0] == login_role
        assert all(permissions[index] for index in (1, 2, 3, 4, 5, 6))
        assert not any(permissions[index] for index in (7, 8, 9))

        settings = Settings(
            _env_file=None,
            assertion_replay_database_url=replay_url,
        )
        _consume_assertion_nonce(settings, nonce)
        with pytest.raises(HTTPException) as replay:
            _consume_assertion_nonce(settings, nonce)
        assert replay.value.status_code == 401
    finally:
        dispose_assertion_replay_engines()
        if replay_engine is not None:
            replay_engine.dispose()
        with admin_engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.internal_assertion_nonces
                WHERE nonce=CAST(:nonce AS uuid)
            """), {"nonce": nonce})
            connection.exec_driver_sql(f"DROP OWNED BY {login_role}")
            connection.exec_driver_sql(f"DROP OWNED BY {group_role}")
            connection.exec_driver_sql(f"DROP ROLE IF EXISTS {login_role}")
            connection.exec_driver_sql(f"DROP ROLE IF EXISTS {group_role}")
        admin_engine.dispose()


def test_python_api_rejects_missing_or_invalid_service_tokens():
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        database_url="sqlite:///unused.sqlite",
        service_token="unit-test-token",
    )
    try:
        client = TestClient(app)
        assert client.get("/api/v1/devices").status_code == 401
        assert client.get(
            "/api/v1/devices",
            headers={"X-Service-Token": "invalid"},
        ).status_code == 401
    finally:
        app.dependency_overrides.clear()


def test_every_private_api_route_requires_the_service_token():
    private_routes = [
        route for route in app.routes
        if isinstance(route, APIRoute) and route.path.startswith("/api/v1/")
    ]

    assert private_routes
    for route in private_routes:
        dependencies = {dependency.call for dependency in route.dependant.dependencies}
        assert require_service_token in dependencies, route.path


def test_production_api_documentation_is_disabled():
    client = TestClient(app)
    assert app.docs_url is None
    assert app.redoc_url is None
    assert app.openapi_url is None
    assert client.get("/docs").status_code == 404
    assert client.get("/redoc").status_code == 404
    assert client.get("/openapi.json").status_code == 404


def test_health_liveness_does_not_depend_on_database():
    response = TestClient(app).get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "live"}


def test_api_can_start_without_database_or_worker_configuration(monkeypatch):
    for name in (
        "DATABASE_URL",
        "API_DATABASE_URL",
        "WORKER_DATABASE_URL",
        "API_CONTRACT_TEST_DATABASE_URL",
        "BOOTSTRAP_TEST_DATABASE_URL",
        "AUTH_RATE_LIMIT_DATABASE_URL",
        "AUTH_DATABASE_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    settings = Settings(_env_file=None)
    app.dependency_overrides[get_settings] = lambda: settings
    try:
        client = TestClient(app)
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 503
        assert settings.api_database_url is None
        assert settings.worker_database_url is None
    finally:
        app.dependency_overrides.clear()


def test_render_api_configuration_requires_only_api_url_and_service_token(monkeypatch):
    monkeypatch.setenv(
        "API_DATABASE_URL",
        "postgresql+psycopg://localhost/water?sslmode=verify-full",
    )
    monkeypatch.setenv("SERVICE_TOKEN", "test-service-token")
    for name in (
        "DATABASE_URL",
        "WORKER_DATABASE_URL",
        "LOCAL_ADMIN_USERNAME",
        "LOCAL_ADMIN_PASSWORD",
        "SESSION_SECRET",
    ):
        monkeypatch.delenv(name, raising=False)

    settings = Settings(_env_file=None)

    assert settings.api_database_url is not None
    assert settings.service_token == "test-service-token"
    assert settings.database_url is None
    assert settings.worker_database_url is None
    assert settings.local_admin_password == ""
    assert settings.session_secret == ""

    app.dependency_overrides[get_settings] = lambda: settings
    try:
        client = TestClient(app)
        assert client.get("/health/live").status_code == 200
        assert client.get("/api/v1/devices").status_code == 401
    finally:
        app.dependency_overrides.clear()


def test_postgres_engine_enforces_verify_full_with_certifi_ca():
    engine = create_database_engine(
        "postgresql+psycopg://db.example.com/water?sslmode=disable"
    )
    try:
        assert engine.url.query["sslmode"] == "verify-full"
        assert engine.url.query["sslrootcert"] == certifi.where()
        assert Path(certifi.where()).is_file()
    finally:
        engine.dispose()


def test_postgres_engine_preserves_an_explicit_trusted_ca(tmp_path):
    ca_file = tmp_path / "synthetic-ca.pem"
    ca_file.write_text("synthetic certificate placeholder", encoding="ascii")
    database_url = URL.create(
        "postgresql+psycopg",
        username="synthetic",
        password="synthetic-only",
        host="db.example.invalid",
        database="water",
        query={
            "sslmode": "verify-full",
            "sslrootcert": str(ca_file),
        },
    ).render_as_string(hide_password=False)
    engine = create_database_engine(database_url)
    try:
        assert engine.url.query["sslmode"] == "verify-full"
        assert engine.url.query["sslrootcert"] == str(ca_file)
    finally:
        engine.dispose()


def test_loopback_postgres_test_engine_may_use_explicit_disable():
    engine = create_database_engine(
        "postgresql+psycopg://127.0.0.1:55432/water?sslmode=disable"
    )
    try:
        assert engine.url.query["sslmode"] == "disable"
    finally:
        engine.dispose()


def test_api_fails_closed_without_a_separate_read_only_database_url(monkeypatch):
    monkeypatch.setattr(
        "app.security.auth._consume_assertion_nonce",
        lambda settings, nonce: None,
    )
    scope_secret = "isolated-python-api-scope-secret"
    settings = Settings(
        _env_file=None,
        database_url="sqlite:///writer.sqlite",
        api_database_url=None,
        service_token="unit-test-token",
        python_scope_secret=scope_secret,
    )
    app.dependency_overrides[get_settings] = lambda: settings
    try:
        response = TestClient(app).get(
            "/api/v1/devices",
            headers=_signed_service_headers("unit-test-token", scope_secret),
        )
        assert response.status_code == 503
        assert response.json()["detail"] == "Read-only API_DATABASE_URL is not configured"
    finally:
        app.dependency_overrides.clear()


def test_readiness_fails_closed_without_a_separate_read_only_database_url():
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        database_url="sqlite:///writer.sqlite",
        api_database_url=None,
    )
    try:
        response = TestClient(app).get("/health/ready")
        assert response.status_code == 503
        assert response.json()["detail"] == "Read-only API_DATABASE_URL is not configured"
    finally:
        app.dependency_overrides.clear()


def test_api_role_guard_rejects_the_existing_broad_database_role():
    settings = Settings(_env_file=None, database_url=_isolated_database_url())
    engine = create_database_engine(settings.database_url)
    try:
        with pytest.raises(HTTPException) as error:
            _validate_api_role(engine)
        assert error.value.status_code == 503
    finally:
        engine.dispose()


def test_read_only_api_contracts_against_isolated_postgres():
    database_url = _isolated_database_url("API_CONTRACT_TEST_DATABASE_URL")
    admin_engine = create_database_engine(database_url)
    marker = secrets.token_hex(4)
    device_id = f"API_CONTRACT_{marker}"
    role = f"wm_api_contract_{marker}"
    password = secrets.token_hex(24)
    with admin_engine.connect() as connection:
        identity = connection.execute(text("""
            SELECT current_database(), current_user, inet_server_addr()::text,
                   inet_server_port()
        """)).one()
    if (
        identity[0] != urlsplit(database_url).path.lstrip("/")
        or identity[1] != "wm_test"
        or not identity[2].startswith(("127.", "172."))
        or identity[3] not in {5432, urlsplit(database_url).port}
    ):
        admin_engine.dispose()
        pytest.fail("Refusing to run API contracts outside the verified local database")
    try:
        with admin_engine.begin() as connection:
            connection.exec_driver_sql(
                f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                f"NOINHERIT PASSWORD '{password}'"
            )
            connection.execute(text("""
                INSERT INTO public.devices (device_id, device_name)
                VALUES (:device_id, :device_name)
            """), {"device_id": device_id, "device_name": device_id})
            connection.execute(text("""
                INSERT INTO public.readings
                    (device_id, recorded_at, flow_rate, total_volume, flow_unit,
                     volume_unit, status, source_type)
                VALUES
                    (:device_id, now() - interval '2 seconds', 2, 100, 'L', 'm3', 'U', 'test'),
                    (:device_id, now() - interval '1 second', 4, 105, 'L', 'm3', 'U', 'test'),
                    (:device_id, now(), 6, 4, 'L', 'm3', 'U', 'test')
            """), {"device_id": device_id})
            connection.exec_driver_sql(
                f"GRANT SELECT ON public.devices, public.readings, "
                f"public.uploaded_files, public.raw_files, "
                f"public.ingestion_outbox, "
                f"public.ingestion_worker_heartbeats TO {role}"
            )

        api_url = URL.create(
            "postgresql+psycopg",
            username=role,
            password=password,
            host="127.0.0.1",
            port=55432,
            database=identity[0],
            query={"sslmode": "disable"},
        ).render_as_string(hide_password=False)
        validation_engine = create_database_engine(api_url)
        try:
            _validate_api_role(validation_engine)
        finally:
            validation_engine.dispose()
        scope_secret = "isolated-python-api-scope-secret"
        settings = Settings(
            _env_file=None,
            api_database_url=api_url,
            service_token="api-contract-test-token",
            python_scope_secret=scope_secret,
            assertion_replay_database_url=_isolated_database_url("DATABASE_URL"),
        )
        app.dependency_overrides[get_settings] = lambda: settings
        client = TestClient(app)
        def assertion_headers(path: str, params: dict[str, str] | None = None) -> dict[str, str]:
            canonical = _canonical_query(params)
            return _signed_service_headers(
                "api-contract-test-token",
                scope_secret,
                path=path,
                query=canonical,
            )
        try:
            with client:
                assert client.get("/health/ready").status_code == 200
                dashboard = client.get(
                    "/api/v1/dashboard",
                    headers=assertion_headers("/api/v1/dashboard"),
                )
                assert dashboard.status_code == 200
                assert {"counts", "devices", "refreshedAt"}.issubset(dashboard.json())
                device_rows = dashboard.json()["devices"]
                assert any(row["device_id"] == device_id for row in device_rows)

                assert client.get(
                    "/api/v1/devices",
                    headers=assertion_headers("/api/v1/devices"),
                ).status_code == 200
                device_detail = client.get(
                    f"/api/v1/devices/{device_id}",
                    headers=assertion_headers(f"/api/v1/devices/{device_id}"),
                )
                assert device_detail.status_code == 200
                assert {"device", "readings"}.issubset(device_detail.json())

                end = datetime.now(timezone.utc)
                start = end - timedelta(days=30)
                query = {
                    "from": start.isoformat(),
                    "to": end.isoformat(),
                    "deviceId": device_id,
                    "page": "1",
                    "pageSize": "25",
                }
                readings = client.get(
                    "/api/v1/readings",
                    params=query,
                    headers=assertion_headers("/api/v1/readings", query),
                )
                assert readings.status_code == 200
                assert {"rows", "total", "page", "pageSize", "devices", "chart"}.issubset(readings.json())

                history = client.get(
                    "/api/v1/readings/history",
                    params=query,
                    headers=assertion_headers("/api/v1/readings/history", query),
                )
                assert history.status_code == 200
                assert "rows" in history.json()

                report_query = {"from": start.isoformat(), "to": end.isoformat(), "deviceId": device_id}
                historical = client.get(
                    "/api/v1/reports/historical",
                    params=report_query,
                    headers=assertion_headers("/api/v1/reports/historical", report_query),
                )
                assert historical.status_code == 200
                assert {"rows", "aggregation", "page", "pageSize", "total"}.issubset(historical.json())
                graphical = client.get(
                    "/api/v1/reports/graphical",
                    params=report_query,
                    headers=assertion_headers("/api/v1/reports/graphical", report_query),
                )
                assert graphical.status_code == 200
                graphical_data = graphical.json()
                assert {
                    "rows", "aggregation", "bucketSeconds", "seriesCount", "pointLimit",
                }.issubset(graphical_data)
                assert graphical_data["seriesCount"] == 1
                assert graphical_data["bucketSeconds"] >= 60
                assert len(graphical_data["rows"]) <= graphical_data["pointLimit"]
                assert len(graphical_data["rows"]) == 1
                assert float(graphical_data["rows"][0]["flow_rate"]) == pytest.approx(4.0)
                assert float(graphical_data["rows"][0]["total_volume"]) == pytest.approx(4.0)
                consumption = client.get(
                    "/api/v1/reports/consumption",
                    params=report_query,
                    headers=assertion_headers("/api/v1/reports/consumption", report_query),
                )
                assert consumption.status_code == 200
                assert {"opening", "closing", "totalConsumption", "history"}.issubset(consumption.json())
                alarms = client.get(
                    "/api/v1/alarms",
                    params={**report_query, "flowLimit": "0"},
                    headers=assertion_headers(
                        "/api/v1/alarms",
                        {**report_query, "flowLimit": "0"},
                    ),
                )
                assert alarms.status_code == 200
                assert {"alarms", "count", "settings"}.issubset(alarms.json())
                metrics = client.get(
                    "/api/v1/metrics",
                    headers=assertion_headers("/api/v1/metrics"),
                )
                assert metrics.status_code == 200
                assert {
                    "queue", "worker", "ingestion", "device_freshness",
                    "database", "api",
                }.issubset(metrics.json())
        finally:
            app.dependency_overrides.clear()
    finally:
        admin_engine.dispose()
        with create_database_engine(database_url).begin() as connection:
            connection.execute(text(
                "DELETE FROM public.readings WHERE device_id=:device_id"
            ), {"device_id": device_id})
            connection.execute(text(
                "DELETE FROM public.devices WHERE device_id=:device_id"
            ), {"device_id": device_id})
            role_exists = connection.execute(text(
                "SELECT 1 FROM pg_roles WHERE rolname=:role"
            ), {"role": role}).scalar_one_or_none()
            if role_exists:
                connection.exec_driver_sql(f"DROP OWNED BY {role}")
                connection.exec_driver_sql(f"DROP ROLE {role}")
