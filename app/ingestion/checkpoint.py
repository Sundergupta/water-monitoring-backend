from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.engine import Connection


def _database_identity(connection: Connection) -> str:
    identity = connection.execute(text("""
        SELECT current_database(),
               COALESCE(inet_server_addr()::text, 'local'),
               COALESCE(inet_server_port(), 0),
               current_schema()
    """)).one()
    return "|".join(str(part) for part in identity)


def assert_queue_lease(
    connection: Connection,
    message_id: str,
    lease_token: str,
) -> None:
    lease = connection.execute(text("""
        SELECT message_id
        FROM public.ingestion_outbox
        WHERE message_id=:message_id
          AND state='processing'
          AND lease_token=:lease_token
          AND lease_until > clock_timestamp()
        FOR UPDATE
    """), {
        "message_id": message_id,
        "lease_token": lease_token,
    }).first()
    if lease is None:
        raise RuntimeError("Ingestion queue lease was lost before chunk commit")


def reset_checkpoint(
    connection: Connection,
    environment_id: str,
    source_type: str,
    raw_file_id: int,
    file_hash: str,
    parser_version: str,
    lease: tuple[str, str] | None = None,
) -> None:
    if lease is not None:
        assert_queue_lease(connection, *lease)
    database_identity = _database_identity(connection)
    connection.execute(text("""
        INSERT INTO public.ingestion_checkpoints
            (database_identity, environment_id, source_type, raw_file_id,
             file_hash, parser_version, last_committed_row,
             inserted_readings, updated_at)
        VALUES
            (:database_identity, :environment_id, CAST(:source_type AS text), :raw_file_id,
             :file_hash, :parser_version, 0,
             (SELECT count(*) FROM public.readings
              WHERE raw_file_id=:raw_file_id
                AND source_type=CAST(:source_type AS text)),
             clock_timestamp())
        ON CONFLICT
            (database_identity, environment_id, source_type, raw_file_id,
             file_hash, parser_version)
        DO UPDATE SET
            last_committed_row = 0,
            inserted_readings = EXCLUDED.inserted_readings,
            updated_at = clock_timestamp()
    """), {
        "database_identity": database_identity,
        "environment_id": environment_id,
        "source_type": source_type,
        "raw_file_id": raw_file_id,
        "file_hash": file_hash,
        "parser_version": parser_version,
    })


def persist_checkpoint(
    connection: Connection,
    environment_id: str,
    source_type: str,
    raw_file_id: int,
    file_hash: str,
    parser_version: str,
    last_committed_row: int,
    lease: tuple[str, str] | None = None,
) -> None:
    if lease is not None:
        assert_queue_lease(connection, *lease)
    database_identity = _database_identity(connection)
    connection.execute(text("""
        INSERT INTO public.ingestion_checkpoints
            (database_identity, environment_id, source_type, raw_file_id,
             file_hash, parser_version, last_committed_row,
             inserted_readings, updated_at)
        VALUES
            (:database_identity, :environment_id, CAST(:source_type AS text), :raw_file_id,
             :file_hash, :parser_version, :last_committed_row,
             (SELECT count(*) FROM public.readings
              WHERE raw_file_id=:raw_file_id
                AND source_type=CAST(:source_type AS text)),
             clock_timestamp())
        ON CONFLICT
            (database_identity, environment_id, source_type, raw_file_id,
             file_hash, parser_version)
        DO UPDATE SET
            last_committed_row = EXCLUDED.last_committed_row,
            inserted_readings = EXCLUDED.inserted_readings,
            updated_at = clock_timestamp()
    """), {
        "database_identity": database_identity,
        "environment_id": environment_id,
        "source_type": source_type,
        "raw_file_id": raw_file_id,
        "file_hash": file_hash,
        "parser_version": parser_version,
        "last_committed_row": last_committed_row,
    })
