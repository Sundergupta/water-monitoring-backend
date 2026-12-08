import logging
from logging.handlers import TimedRotatingFileHandler
import os
import signal
import sys
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.database import create_database_engine
from app.workers.file_reader import UniversalFileReader


def acquire_lock(lock_path: Path | None = None):
    lock_path = lock_path or ROOT / ".worker.lock"
    lock_handle = open(lock_path, "a+b")
    lock_handle.seek(0, os.SEEK_END)
    if lock_handle.tell() == 0:
        lock_handle.write(b"\0")
        lock_handle.flush()
    lock_handle.seek(0)
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(lock_handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (OSError, BlockingIOError):
        lock_handle.close()
        raise RuntimeError("Another Python reader instance holds the worker lock")
    return lock_handle


def release_lock(lock_handle):
    if os.name == "nt":
        import msvcrt
        lock_handle.seek(0)
        msvcrt.locking(lock_handle.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
    lock_handle.close()


def worker_database_url(settings: Settings) -> str:
    if not settings.worker_database_url:
        raise RuntimeError("WORKER_DATABASE_URL is not configured")
    return settings.worker_database_url


def validate_worker_role(engine: Engine) -> None:
    with engine.connect() as connection:
        permissions = connection.execute(text("""
            SELECT r.rolsuper AS superuser,
                   r.rolcreatedb AS create_database,
                   r.rolcreaterole AS create_role,
                   has_database_privilege(current_user, current_database(), 'CREATE') AS database_create,
                   has_schema_privilege(current_user, 'public', 'CREATE') AS schema_create,
                   has_table_privilege('public.devices', 'INSERT') AS devices_insert,
                   has_column_privilege('public.devices', 'device_id', 'SELECT') AS devices_select_key,
                   has_column_privilege('public.devices', 'device_name', 'SELECT') AS devices_select_name,
                   has_table_privilege('public.devices', 'UPDATE') AS devices_update,
                   has_table_privilege('public.devices', 'DELETE') AS devices_delete,
                   has_table_privilege('public.readings', 'INSERT') AS readings_insert,
                   has_column_privilege('public.readings', 'device_id', 'SELECT') AS readings_select_device,
                   has_column_privilege('public.readings', 'recorded_at', 'SELECT') AS readings_select_timestamp,
                   has_column_privilege('public.readings', 'source_type', 'SELECT') AS readings_select_source,
                   has_column_privilege('public.readings', 'flow_rate', 'SELECT') AS readings_select_flow,
                   has_column_privilege('public.readings', 'total_volume', 'SELECT') AS readings_select_volume,
                   has_table_privilege('public.readings', 'UPDATE') AS readings_update,
                   has_table_privilege('public.readings', 'DELETE') AS readings_delete,
                   has_table_privilege('public.raw_files', 'INSERT') AS raw_files_insert,
                   has_column_privilege('public.raw_files', 'id', 'SELECT') AS raw_files_select_id,
                   has_column_privilege('public.raw_files', 'file_hash', 'SELECT') AS raw_files_select_hash,
                   has_column_privilege('public.raw_files', 'source_type', 'SELECT') AS raw_files_select_source,
                   has_column_privilege('public.raw_files', 'file_name', 'SELECT') AS raw_files_select_name,
                   has_column_privilege('public.raw_files', 'processing_status', 'UPDATE') AS raw_files_update_status,
                   has_column_privilege('public.raw_files', 'file_name', 'UPDATE') AS raw_files_update_name,
                   has_table_privilege('public.raw_files', 'DELETE') AS raw_files_delete,
                   has_sequence_privilege('public.readings_id_seq', 'USAGE') AS readings_sequence_usage,
                   has_sequence_privilege('public.raw_files_id_seq', 'USAGE') AS raw_files_sequence_usage,
                   EXISTS (
                       SELECT 1 FROM pg_auth_members m
                       JOIN pg_roles r2 ON r2.oid = m.member
                       WHERE r2.rolname = current_user
                   ) AS has_role_memberships
            FROM pg_roles r
            WHERE r.rolname = current_user
        """)).mappings().one_or_none()
    if permissions is None:
        raise RuntimeError("Could not verify the worker database role")

    forbidden = (
        "superuser", "create_database", "create_role", "database_create",
        "schema_create", "devices_select_name", "devices_update", "devices_delete",
        "readings_select_flow", "readings_select_volume", "readings_update",
        "readings_delete", "raw_files_update_name", "raw_files_delete",
        "raw_files_select_name", "has_role_memberships",
    )
    required = (
        "devices_insert", "devices_select_key", "readings_insert",
        "readings_select_device", "readings_select_timestamp", "readings_select_source",
        "raw_files_insert", "raw_files_select_id", "raw_files_select_hash",
        "raw_files_select_source", "raw_files_update_status",
        "readings_sequence_usage", "raw_files_sequence_usage",
    )
    unexpected = [name for name in forbidden if permissions[name]]
    missing = [name for name in required if not permissions[name]]
    if unexpected or missing:
        raise RuntimeError(
            "Worker database role failed restricted-permission checks; "
            f"unexpected={unexpected}, missing={missing}"
        )


def main():
    try:
        lock_handle = acquire_lock()
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1) from error
    settings = Settings()
    settings.shutdown_marker.unlink(missing_ok=True)
    settings.log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("water-python-reader")
    logger.setLevel(logging.INFO)
    handler = TimedRotatingFileHandler(settings.log_dir / "python-reader.log", when="D", backupCount=21)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    try:
        database_url = worker_database_url(settings)
    except RuntimeError as error:
        logger.error("%s; refusing to start.", error)
        release_lock(lock_handle)
        raise SystemExit(2)
    engine = create_database_engine(database_url)
    try:
        validate_worker_role(engine)
    except Exception as error:
        logger.error("Worker database role validation failed: %s", error)
        engine.dispose()
        release_lock(lock_handle)
        raise SystemExit(2) from error
    reader = UniversalFileReader(settings, engine, logger)

    def request_stop(_signum, _frame):
        logger.info("Shutdown requested; finishing current scan")
        reader.stop()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    try:
        reader.run()
    finally:
        engine.dispose()
        settings.shutdown_marker.unlink(missing_ok=True)
        release_lock(lock_handle)


if __name__ == "__main__":
    main()
