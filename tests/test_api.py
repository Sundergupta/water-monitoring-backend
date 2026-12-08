from fastapi.testclient import TestClient
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute
import certifi

from app.config import Settings
from app.database import create_database_engine
from app.main import _validate_api_role, app
from app.config import get_settings
from app.security.auth import require_service_token


def test_python_api_protects_business_routes_when_token_is_missing():
    app.dependency_overrides[get_settings] = lambda: Settings(
        database_url="sqlite:///unused.sqlite",
        service_token="",
    )
    try:
        response = TestClient(app).get("/api/v1/devices")
        assert response.status_code == 503
    finally:
        app.dependency_overrides.clear()


def test_python_api_rejects_missing_or_invalid_service_tokens():
    app.dependency_overrides[get_settings] = lambda: Settings(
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


def test_api_can_start_without_database_or_worker_configuration():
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
        "postgresql+psycopg://localhost/water?sslmode=disable"
    )
    try:
        assert engine.url.query["sslmode"] == "verify-full"
        assert engine.url.query["sslrootcert"] == certifi.where()
        assert Path(certifi.where()).is_file()
    finally:
        engine.dispose()


def test_api_fails_closed_without_a_separate_read_only_database_url():
    settings = Settings(
        database_url="sqlite:///writer.sqlite",
        api_database_url=None,
        service_token="unit-test-token",
    )
    app.dependency_overrides[get_settings] = lambda: settings
    try:
        response = TestClient(app).get(
            "/api/v1/devices",
            headers={"X-Service-Token": "unit-test-token"},
        )
        assert response.status_code == 503
        assert response.json()["detail"] == "Read-only API_DATABASE_URL is not configured"
    finally:
        app.dependency_overrides.clear()


def test_readiness_fails_closed_without_a_separate_read_only_database_url():
    app.dependency_overrides[get_settings] = lambda: Settings(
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
    settings = Settings()
    engine = create_database_engine(settings.database_url)
    try:
        with pytest.raises(HTTPException) as error:
            _validate_api_role(engine)
        assert error.value.status_code == 503
    finally:
        engine.dispose()


def test_read_only_api_contracts_against_neon(monkeypatch):
    monkeypatch.setattr("app.main._validate_api_role", lambda engine: None)
    settings = Settings()
    app.dependency_overrides[get_settings] = lambda: settings.model_copy(
        update={
            "api_database_url": settings.database_url,
            "service_token": "api-contract-test-token",
        }
    )
    client = TestClient(app)
    headers = {"X-Service-Token": "api-contract-test-token"}
    try:
        dashboard = client.get("/api/v1/dashboard", headers=headers)
        assert dashboard.status_code == 200
        assert {"counts", "devices", "refreshedAt"}.issubset(dashboard.json())
        device_rows = dashboard.json()["devices"]
        assert device_rows
        device_id = device_rows[0]["device_id"]

        assert client.get("/api/v1/devices", headers=headers).status_code == 200
        device_detail = client.get(f"/api/v1/devices/{device_id}", headers=headers)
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
        readings = client.get("/api/v1/readings", params=query, headers=headers)
        assert readings.status_code == 200
        assert {"rows", "total", "page", "pageSize", "devices", "chart"}.issubset(readings.json())

        history = client.get("/api/v1/readings/history", params=query, headers=headers)
        assert history.status_code == 200
        assert "rows" in history.json()

        report_query = {"from": start.isoformat(), "to": end.isoformat(), "deviceId": device_id}
        historical = client.get("/api/v1/reports/historical", params=report_query, headers=headers)
        assert historical.status_code == 200
        assert {"rows", "aggregation", "page", "pageSize", "total"}.issubset(historical.json())
        graphical = client.get("/api/v1/reports/graphical", params=report_query, headers=headers)
        assert graphical.status_code == 200
        assert "rows" in graphical.json()
        consumption = client.get("/api/v1/reports/consumption", params=report_query, headers=headers)
        assert consumption.status_code == 200
        assert {"opening", "closing", "totalConsumption", "history"}.issubset(consumption.json())
        alarms = client.get(
            "/api/v1/alarms",
            params={**report_query, "flowLimit": "0"},
            headers=headers,
        )
        assert alarms.status_code == 200
        assert {"alarms", "count", "settings"}.issubset(alarms.json())
    finally:
        app.dependency_overrides.clear()
