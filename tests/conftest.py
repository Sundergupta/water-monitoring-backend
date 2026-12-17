import os
from urllib.parse import urlsplit

import pytest


_DATABASE_URLS = (
    "DATABASE_URL",
    "API_DATABASE_URL",
    "WORKER_DATABASE_URL",
    "API_CONTRACT_TEST_DATABASE_URL",
    "BOOTSTRAP_TEST_DATABASE_URL",
    "AUTH_RATE_LIMIT_DATABASE_URL",
    "AUTH_DATABASE_URL",
    "ASSERTION_REPLAY_DATABASE_URL",
    "ALERT_DATABASE_URL",
)
_LOCAL_TEST_DATABASES = {
    "water_monitoring_test",
    "water_monitoring_closure_test",
}


def pytest_sessionstart(session):
    del session
    for name in _DATABASE_URLS:
        value = os.environ.get(name)
        if not value:
            continue
        parts = urlsplit(value)
        if (
            parts.hostname != "127.0.0.1"
            or parts.port != 55432
            or parts.path.lstrip("/") not in _LOCAL_TEST_DATABASES
            or parts.username != "wm_test"
        ):
            raise pytest.UsageError(
                f"{name} must target a whitelisted local PostgreSQL test database; "
                "remote database URLs are refused."
            )
