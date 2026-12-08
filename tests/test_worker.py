import logging
import subprocess
import sys

import pytest
from sqlalchemy import create_engine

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
    settings = Settings()
    engine = create_database_engine(settings.database_url)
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
