import logging
import os
import subprocess
import sys
import uuid
from urllib.parse import urlsplit

import pytest
from sqlalchemy import create_engine, text

from app.config import _default_data_root
from app.config import Settings
from app.database import create_database_engine
from app.workers.file_reader import UniversalFileReader
from scripts.run_worker import (
    acquire_lock,
    release_lock,
    validate_worker_role,
    worker_database_url,
)


def test_worker_requires_a_separate_runtime_database_url():
    settings = Settings(
        _env_file=None,
        database_url="sqlite:///migration.sqlite",
        worker_database_url=None,
    )
    with pytest.raises(RuntimeError, match="WORKER_DATABASE_URL is not configured"):
        worker_database_url(settings)


def test_default_data_root_is_linux_compatible():
    assert _default_data_root("posix").name == "water-monitoring"


def test_worker_role_guard_rejects_the_existing_broad_database_role():
    database_url = os.environ.get("DATABASE_URL", "")
    parts = urlsplit(database_url)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.path.lstrip("/") != "water_monitoring_test"
        or parts.username != "wm_test"
    ):
        pytest.skip("Requires the explicit isolated PostgreSQL test database")
    settings = Settings(_env_file=None, database_url=database_url)
    engine = create_database_engine(settings.database_url, principal="ingestion_worker")
    try:
        with pytest.raises(RuntimeError, match="failed restricted-permission checks"):
            validate_worker_role(engine)
    finally:
        engine.dispose()


def test_worker_fails_closed_without_exact_allowlist(tmp_path):
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    path = incoming / "test_not_authorized.csv"
    path.write_text(
        "device_id,timestamp,flow_rate,total_volume,status\n"
        "NOT_AUTHORIZED,2026-12-08T10:00:00+05:30,1,2,U\n",
        encoding="utf-8",
    )
    settings = Settings(
        _env_file=None,
        database_url="sqlite:///unused.sqlite",
        incoming_dir=incoming,
        processed_dir=tmp_path / "processed",
        failed_dir=tmp_path / "failed",
        log_dir=tmp_path / "logs",
        state_db=tmp_path / "state.sqlite",
        shutdown_marker=tmp_path / "shutdown",
        authorized_test_filename="",
    )
    reader = UniversalFileReader(settings, create_engine("sqlite://"), logging.getLogger("test"))
    reader._consider(path)

    import sqlite3
    with sqlite3.connect(settings.state_db) as connection:
        state = connection.execute(
            "SELECT status FROM file_status WHERE file_name=?",
            (path.name,),
        ).fetchone()
    assert state == ("blocked_not_authorized",)
    assert not (settings.processed_dir / path.name).exists()


def test_worker_heartbeat_records_running_and_stopped_state(tmp_path):
    database_url = os.environ.get("DATABASE_URL", "")
    parts = urlsplit(database_url)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.path.lstrip("/") != "water_monitoring_test"
        or parts.username != "wm_test"
    ):
        pytest.skip("Requires the explicit isolated PostgreSQL test database")
    engine = create_database_engine(database_url)
    reader = UniversalFileReader(
        Settings(
            _env_file=None,
            database_url=database_url,
            incoming_dir=tmp_path / "incoming",
            processed_dir=tmp_path / "processed",
            failed_dir=tmp_path / "failed",
            log_dir=tmp_path / "logs",
            state_db=tmp_path / "state.sqlite",
            shutdown_marker=tmp_path / "shutdown",
        ),
        engine,
        logging.getLogger("test"),
    )
    reader.worker_id = f"test-heartbeat-{uuid.uuid4()}"
    try:
        reader._record_worker_heartbeat("running", force=True)
        with engine.connect() as connection:
            running = connection.execute(
                text("SELECT state, stopped_at FROM public.ingestion_worker_heartbeats WHERE worker_id=:id"),
                {"id": reader.worker_id},
            ).one()
        assert running == ("running", None)

        reader._record_worker_heartbeat("stopped", force=True)
        with engine.connect() as connection:
            stopped = connection.execute(
                text("SELECT state, stopped_at FROM public.ingestion_worker_heartbeats WHERE worker_id=:id"),
                {"id": reader.worker_id},
            ).one()
        assert stopped.state == "stopped"
        assert stopped.stopped_at is not None
    finally:
        with engine.begin() as connection:
            connection.execute(
                text("DELETE FROM public.ingestion_worker_heartbeats WHERE worker_id=:id"),
                {"id": reader.worker_id},
            )
        engine.dispose()


def test_second_independent_reader_cannot_acquire_os_lock(tmp_path):
    lock_path = tmp_path / ".worker.lock"
    lock_handle = acquire_lock(lock_path)
    try:
        child_code = (
            "from pathlib import Path; "
            "from scripts.run_worker import acquire_lock; "
            f"acquire_lock(Path({str(lock_path)!r}))"
        )
        result = subprocess.run(
            [sys.executable, "-c", child_code],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        assert result.returncode != 0
        assert "Another Python reader instance holds the worker lock" in result.stderr
    finally:
        release_lock(lock_handle)


def test_worker_lock_uses_configured_writable_path(tmp_path, monkeypatch):
    lock_path = tmp_path / "worker.lock"
    monkeypatch.setenv("WORKER_LOCK_PATH", str(lock_path))
    lock_handle = acquire_lock()
    try:
        assert lock_path.is_file()
    finally:
        release_lock(lock_handle)
