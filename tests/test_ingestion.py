import hashlib
import ipaddress
import json
import logging
import sqlite3
import tempfile
import time
import csv
from pathlib import Path

import os
import pytest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import urlsplit

from app.config import Settings
from app.ingestion.local_queue import DurableLocalQueue
from app.ingestion.raw_storage import LocalRawStorage, UnsafeStoragePathError
from app.database import create_database_engine
from app.ingestion.postgres_queue import PostgresDurableQueue
from app.ingestion.batch_insert import copy_readings_staging
from app.workers.file_reader import UniversalFileReader
from sqlalchemy import text
from scripts.benchmark_actual_workers import _available_memory_bytes


def _require_test_memory(minimum_mib: int) -> None:
    available = _available_memory_bytes()
    if available is not None and available < minimum_mib * 1024 * 1024:
        pytest.skip(
            f"Test requires {minimum_mib} MiB available RAM; "
            f"found {available // (1024 * 1024)} MiB"
        )


def _isolated_engine():
    database_url = os.environ.get("DATABASE_URL", "")
    parts = urlsplit(database_url)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.path.lstrip("/") != "water_monitoring_test"
        or parts.username != "wm_test"
    ):
        pytest.skip("Requires the verified isolated PostgreSQL test database")
    engine = create_database_engine(database_url, principal="ingestion_worker")
    with engine.connect() as connection:
        identity = connection.execute(text("""
            SELECT current_database(), inet_server_addr()::text,
                   inet_server_port(), current_schema(), current_user
        """)).one()
    server_address = ipaddress.ip_interface(identity[1]).ip
    if (
        identity[0] != "water_monitoring_test"
        or identity[2] not in {5432, parts.port}
        or identity[3:] != ("public", "wm_test")
        or not (server_address.is_loopback or server_address.is_private)
    ):
        engine.dispose()
        raise RuntimeError("Refusing to mutate a database with an unexpected identity")
    migration = Path(__file__).resolve().parents[1] / "migrations" / "isolated" / "phase5_ingestion_checkpoints.sql"
    with engine.begin() as connection:
        for statement in migration.read_text(encoding="utf-8").split(";"):
            if statement.strip():
                connection.exec_driver_sql(statement)
    return engine


def _reset_isolated_tables(engine):
    with engine.begin() as connection:
        connection.execute(text("""
            TRUNCATE TABLE public.readings, public.raw_files,
                public.ingestion_outbox RESTART IDENTITY CASCADE
        """))


def _synthetic_rows(count, prefix="TX"):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [{
        "device_id": f"{prefix}_{index:06d}",
        "timestamp": (start + timedelta(seconds=index)).isoformat(),
        "flow_rate": str(index),
        "total_volume": str(index),
        "flow_unit": "L",
        "volume_unit": "m3",
        "status": "U",
    } for index in range(count)]


def test_raw_storage_archives_once_and_verifies_checksum():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        source = root / "test_fixture.csv"
        source.write_text("device_id,timestamp\nTEST_01,2026-12-01T00:00:00Z\n", encoding="utf-8")
        storage = LocalRawStorage(root / "archive")
        first = storage.archive(source)
        second = storage.archive(source)
        assert first["file_hash"] == second["file_hash"]
        assert first["file_hash"] == hashlib.sha256(source.read_bytes()).hexdigest()
        assert storage.replay(first["archive_path"]) == source.read_bytes()


def test_raw_storage_rejects_path_traversal():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        storage = LocalRawStorage(root / "archive")
        try:
            storage._safe_name("../outside.csv")
            assert False, "Expected UnsafeStoragePathError"
        except UnsafeStoragePathError:
            pass


def test_durable_queue_claim_ack_fail_replay_and_metrics():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
        queue = DurableLocalQueue(Path(directory) / "queue.sqlite", visibility_timeout_seconds=1)
        message_id = queue.register("sha256:test", {"file_name": "test.csv"})
        claimed = queue.claim("worker-a")
        assert claimed["message_id"] == message_id
        queue.fail(message_id, claimed["lease_token"], "database unavailable")
        assert queue.metrics()["ready"] == 1

        time.sleep(2)
        claimed = queue.claim("worker-b")
        assert claimed is not None
        queue.acknowledge(message_id, claimed["lease_token"])
        assert queue.metrics()["done"] == 1


def test_duplicate_queue_registration_is_idempotent():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
        queue = DurableLocalQueue(Path(directory) / "queue.sqlite")
        first = queue.register("sha256:same", {"file_name": "same.csv"})
        second = queue.register("sha256:same", {"file_name": "different-name.csv"})
        assert first == second


def test_expired_queue_lease_is_recovered_for_another_worker():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
        queue = DurableLocalQueue(Path(directory) / "queue.sqlite", visibility_timeout_seconds=1)
        message_id = queue.register("sha256:lease", {"file_name": "lease.csv"})
        first = queue.claim("worker-crashed")
        assert first is not None
        time.sleep(1.2)
        second = queue.claim("worker-recovery")
        assert second is not None
        assert second["message_id"] == message_id


def test_queue_lease_renewal_prevents_expiry():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
        queue = DurableLocalQueue(Path(directory) / "queue.sqlite", visibility_timeout_seconds=1)
        message_id = queue.register("sha256:renew", {"file_name": "renew.csv"})
        claimed = queue.claim("worker-renew")
        assert claimed is not None
        time.sleep(0.6)
        assert queue.renew(message_id, claimed["lease_token"], 2) is True
        time.sleep(0.6)
        reclaimed = queue.claim("worker-other")
        assert reclaimed is None


def test_copy_chunk_resume_is_idempotent():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        rows = _synthetic_rows(100)
        digest = hashlib.sha256(b"synthetic-checkpoint-fixture").hexdigest()
        with engine.begin() as connection:
            raw_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('checkpoint.csv', :hash, 'test', 'processing')
                RETURNING id
            """), {"hash": digest}).scalar_one()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
            stale = Path(directory) / f"{digest}.json"
            stale.write_text(json.dumps({
                "file_hash": digest,
                "raw_file_id": raw_id,
                "last_row": 100,
                "inserted": 100,
            }), encoding="utf-8")
            inserted = copy_readings_staging(
                engine,
                iter(rows),
                "test",
                raw_file_id=raw_id,
                chunk_size=5000,
                file_hash=digest,
                environment_id="test-checkpoint",
                parser_version="test-csv-v1",
            )
            resumed = copy_readings_staging(
                engine,
                iter(rows),
                "test",
                raw_file_id=raw_id,
                chunk_size=5000,
                file_hash=digest,
                environment_id="test-checkpoint",
                parser_version="test-csv-v1",
            )
        with engine.connect() as connection:
            count = connection.execute(text("SELECT count(*) FROM public.readings")).scalar_one()
            checkpoint_row = connection.execute(text("""
                SELECT database_identity, environment_id, source_type, raw_file_id,
                       file_hash, parser_version, last_committed_row,
                       inserted_readings
                FROM public.ingestion_checkpoints
            """)).one()
        assert inserted == 100
        assert resumed == 0
        assert count == 100
        assert checkpoint_row[1:] == (
            "test-checkpoint", "test", raw_id, digest, "test-csv-v1", 100, 100,
        )
        assert checkpoint_row[0].startswith("water_monitoring_test|")
        allowed_ports = {5432, urlsplit(os.environ["DATABASE_URL"]).port}
        assert any(
            checkpoint_row[0].endswith(f"|{port}|public")
            for port in allowed_ports
        )
    finally:
        engine.dispose()


def test_sensor_parameters_commit_with_readings_and_checkpoint():
    engine = _isolated_engine()
    suffix = hashlib.sha256(os.urandom(16)).hexdigest()[:10]
    device_id = f"SENSOR_E2E_{suffix}"
    parameter_specs = {
        "syn_flow_rate": ("numeric", "synthetic-flow-unit", None, None),
        "syn_total_volume": ("numeric", "synthetic-volume-unit", None, None),
        "syn_ph": ("numeric", None, "5", "10"),
        "syn_bod": ("numeric", None, "0", "10"),
        "syn_cod": ("numeric", None, None, None),
        "syn_tss": ("numeric", None, "0", "5"),
        "syn_device_status": ("status", None, None, None),
        "syn_sensor_health": ("text", None, None, None),
    }
    parameter_codes = {
        name: f"{name}_{suffix}" for name in parameter_specs
    }
    digest = hashlib.sha256(f"sensor-fixture-{suffix}".encode()).hexdigest()
    row = {
        "device_id": device_id,
        "timestamp": "2026-12-01T10:00:00+00:00",
        "flow_rate": "1.25",
        "total_volume": "2.50",
        "flow_unit": "synthetic-flow-unit",
        "volume_unit": "synthetic-volume-unit",
        "status": "U",
        "parameter_values": [
            {
                "parameter_code": parameter_codes["syn_flow_rate"],
                "raw_value": "1.25",
                "unit": "synthetic-flow-unit",
                "calibration_metadata": {"calibration_id": "synthetic-only"},
            },
            {
                "parameter_code": parameter_codes["syn_total_volume"],
                "raw_value": "2.50",
                "unit": "synthetic-volume-unit",
                "calibration_metadata": {"calibration_id": "synthetic-only"},
            },
            {
                "parameter_code": parameter_codes["syn_ph"],
                "raw_value": "7.20",
                "unit": "synthetic-ph-unit",
                "calibration_metadata": {"calibration_id": "synthetic-only"},
            },
            {
                "parameter_code": parameter_codes["syn_bod"],
                "raw_value": None,
                "unit": "synthetic-bod-unit",
                "calibration_metadata": {},
            },
            {
                "parameter_code": parameter_codes["syn_cod"],
                "raw_value": "not-a-number",
                "unit": "synthetic-cod-unit",
                "calibration_metadata": {},
            },
            {
                "parameter_code": parameter_codes["syn_tss"],
                "raw_value": "6.00",
                "unit": "synthetic-tss-unit",
                "calibration_metadata": {},
            },
            {
                "parameter_code": parameter_codes["syn_device_status"],
                "raw_value": "online",
                "unit": None,
                "calibration_metadata": {},
            },
            {
                "parameter_code": parameter_codes["syn_sensor_health"],
                "raw_value": "good",
                "unit": None,
                "calibration_metadata": {},
            },
        ],
    }
    try:
        _reset_isolated_tables(engine)
        with engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO public.monitoring_parameters
                    (code, display_name, value_kind, default_unit,
                     validation_min, validation_max, active)
                VALUES (:code, :display_name, :value_kind, :default_unit,
                        CAST(:validation_min AS numeric),
                        CAST(:validation_max AS numeric), true)
            """), [
                {
                    "code": parameter_codes[name],
                    "display_name": f"Synthetic {name}",
                    "value_kind": kind,
                    "default_unit": unit,
                    "validation_min": minimum,
                    "validation_max": maximum,
                }
                for name, (kind, unit, minimum, maximum) in parameter_specs.items()
            ])
            raw_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES (:file_name, :file_hash, 'test', 'processing')
                RETURNING id
            """), {
                "file_name": f"sensor_e2e_{suffix}.csv",
                "file_hash": digest,
            }).scalar_one()

        inserted = copy_readings_staging(
            engine,
            [row],
            "test",
            raw_file_id=raw_id,
            file_hash=digest,
            environment_id=f"sensor-e2e-{suffix}",
            parser_version="sensor-test-v1",
        )
        replayed = copy_readings_staging(
            engine,
            [row],
            "test",
            raw_file_id=raw_id,
            file_hash=digest,
            environment_id=f"sensor-e2e-{suffix}",
            parser_version="sensor-test-v1",
        )
        with engine.connect() as connection:
            values = {
                item.parameter_code: item
                for item in connection.execute(text("""
                    SELECT parameter_code, raw_value, validated_numeric_value,
                           validated_text_value, unit, quality_flag,
                           calibration_metadata
                    FROM public.reading_parameter_values
                    WHERE reading_id = (
                        SELECT id FROM public.readings WHERE device_id=:device_id
                    )
                """), {"device_id": device_id}).mappings()
            }
            checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints
                WHERE file_hash=:file_hash
            """), {"file_hash": digest}).one()
        assert inserted == 1
        assert replayed == 0
        assert len(values) == 8
        assert values[parameter_codes["syn_ph"]].quality_flag == "valid"
        assert values[parameter_codes["syn_ph"]].validated_numeric_value == Decimal("7.20")
        assert values[parameter_codes["syn_ph"]].unit == "synthetic-ph-unit"
        assert values[parameter_codes["syn_ph"]].calibration_metadata == {
            "calibration_id": "synthetic-only"
        }
        assert values[parameter_codes["syn_bod"]].quality_flag == "missing"
        assert values[parameter_codes["syn_bod"]].validated_numeric_value is None
        assert values[parameter_codes["syn_cod"]].quality_flag == "invalid"
        assert values[parameter_codes["syn_cod"]].validated_numeric_value is None
        assert values[parameter_codes["syn_tss"]].quality_flag == "invalid"
        assert values[parameter_codes["syn_tss"]].validated_numeric_value is None
        assert values[parameter_codes["syn_device_status"]].validated_text_value == "online"
        assert values[parameter_codes["syn_sensor_health"]].validated_text_value == "good"
        assert checkpoint == (1, 1)

        invalid_row = dict(row)
        invalid_row["device_id"] = f"{device_id}_ROLLBACK"
        invalid_row["parameter_values"] = [{
            "parameter_code": f"unknown_{suffix}",
            "raw_value": "1",
            "unit": None,
            "calibration_metadata": {},
        }]
        with pytest.raises(ValueError, match="missing or inactive"):
            copy_readings_staging(engine, [invalid_row], "test")
        with engine.connect() as connection:
            rolled_back = connection.execute(text("""
                SELECT count(*) FROM public.readings WHERE device_id=:device_id
            """), {"device_id": invalid_row["device_id"]}).scalar_one()
        assert rolled_back == 0
    finally:
        with engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.reading_parameter_values
                WHERE reading_id IN (
                    SELECT id FROM public.readings WHERE device_id LIKE :prefix
                )
            """), {"prefix": f"{device_id}%"})
            connection.execute(text("""
                DELETE FROM public.readings WHERE device_id LIKE :prefix
            """), {"prefix": f"{device_id}%"})
            connection.execute(text("""
                DELETE FROM public.raw_files WHERE file_hash=:file_hash
            """), {"file_hash": digest})
            connection.execute(text("""
                DELETE FROM public.devices WHERE device_id LIKE :prefix
            """), {"prefix": f"{device_id}%"})
            connection.execute(text("""
                DELETE FROM public.monitoring_parameters
                WHERE code = ANY(:codes)
            """), {"codes": list(parameter_codes.values())})
        engine.dispose()


def test_committed_checkpoint_survives_interruption_and_replay():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        rows = _synthetic_rows(10000, prefix="INTERRUPT")
        digest = hashlib.sha256(b"interrupted-chunk-fixture").hexdigest()
        with engine.begin() as connection:
            raw_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('interrupted.csv', :hash, 'test', 'processing')
                RETURNING id
            """), {"hash": digest}).scalar_one()

        def interrupted_rows():
            yield from rows[:5000]
            raise RuntimeError("injected interruption after committed chunk")

        with pytest.raises(RuntimeError, match="injected interruption"):
            copy_readings_staging(
                engine, interrupted_rows(), "test", raw_file_id=raw_id,
                chunk_size=5000, file_hash=digest, parser_version="test-csv-v1",
            )
        with engine.connect() as connection:
            first_count = connection.execute(text("""
                SELECT count(*) FROM public.readings WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).scalar_one()
            checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).one()
        assert first_count == 5000
        assert checkpoint == (5000, 5000)

        inserted = copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=raw_id,
            chunk_size=5000, file_hash=digest, parser_version="test-csv-v1",
        )
        with engine.connect() as connection:
            final_count = connection.execute(text("""
                SELECT count(*) FROM public.readings WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).scalar_one()
            final_checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).one()
            exact_values = connection.execute(text("""
                SELECT count(*)
                FROM public.readings
                WHERE raw_file_id=:raw_id
                  AND flow_rate::text = total_volume::text
            """), {"raw_id": raw_id}).scalar_one()
        assert inserted == 5000
        assert final_count == 10000
        assert final_checkpoint == (10000, 10000)
        assert exact_values == 10000
    finally:
        engine.dispose()


def test_database_reset_and_reused_raw_file_id_do_not_skip_rows():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        rows = _synthetic_rows(100, prefix="RESET")
        digest = hashlib.sha256(b"reused-raw-id-fixture").hexdigest()

        def add_file_and_import():
            with engine.begin() as connection:
                raw_id = connection.execute(text("""
                    INSERT INTO public.raw_files
                        (file_name, file_hash, source_type, processing_status)
                    VALUES ('reused.csv', :hash, 'test', 'processing')
                    RETURNING id
                """), {"hash": digest}).scalar_one()
            inserted = copy_readings_staging(
                engine, iter(rows), "test", raw_file_id=raw_id,
                chunk_size=5000, file_hash=digest, parser_version="test-csv-v1",
            )
            return raw_id, inserted

        old_raw_id, first_inserted = add_file_and_import()
        _reset_isolated_tables(engine)
        new_raw_id, second_inserted = add_file_and_import()
        with engine.connect() as connection:
            count = connection.execute(text("SELECT count(*) FROM public.readings")).scalar_one()
            checkpoint_count = connection.execute(text("""
                SELECT count(*) FROM public.ingestion_checkpoints
                WHERE raw_file_id=:raw_id
            """), {"raw_id": new_raw_id}).scalar_one()
        assert old_raw_id == new_raw_id
        assert first_inserted == second_inserted == 100
        assert count == 100
        assert checkpoint_count == 1
    finally:
        engine.dispose()


def test_reading_reset_does_not_leave_checkpoint_ahead_of_durable_data():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        rows = _synthetic_rows(100, prefix="READING_RESET")
        digest = hashlib.sha256(b"reading-reset-fixture").hexdigest()
        with engine.begin() as connection:
            raw_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('reading-reset.csv', :hash, 'test', 'processing')
                RETURNING id
            """), {"hash": digest}).scalar_one()
        first = copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=raw_id, chunk_size=5000,
            file_hash=digest, parser_version="test-csv-v1",
        )
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE public.readings RESTART IDENTITY CASCADE"))
        with engine.connect() as connection:
            assert connection.execute(text(
                "SELECT count(*) FROM public.ingestion_checkpoints"
            )).scalar_one() == 1
            assert connection.execute(text(
                "SELECT count(*) FROM public.readings"
            )).scalar_one() == 0
        replayed = copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=raw_id, chunk_size=5000,
            file_hash=digest, parser_version="test-csv-v1",
        )
        with engine.connect() as connection:
            count, last_row, checkpoint_count = connection.execute(text("""
                SELECT count(*), max(last_committed_row), max(inserted_readings)
                FROM public.readings
                JOIN public.ingestion_checkpoints USING (raw_file_id)
            """)).one()
        assert first == replayed == 100
        assert (count, last_row, checkpoint_count) == (100, 100, 100)
    finally:
        engine.dispose()


def test_duplicate_file_checkpoint_tracks_committed_position_without_owned_rows():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        rows = _synthetic_rows(100, prefix="DUPLICATE_FILE")
        first_hash = hashlib.sha256(b"duplicate-file-first").hexdigest()
        second_hash = hashlib.sha256(b"duplicate-file-second").hexdigest()
        with engine.begin() as connection:
            first_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('first-duplicate.csv', :hash, 'test', 'processing')
                RETURNING id
            """), {"hash": first_hash}).scalar_one()
            second_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('second-duplicate.csv', :hash, 'test', 'processing')
                RETURNING id
            """), {"hash": second_hash}).scalar_one()

        assert copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=first_id, chunk_size=5000,
            file_hash=first_hash, parser_version="test-csv-v1",
        ) == 100
        assert copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=second_id, chunk_size=5000,
            file_hash=second_hash, parser_version="test-csv-v1",
        ) == 0

        with engine.connect() as connection:
            reading_count = connection.execute(text(
                "SELECT count(*) FROM public.readings"
            )).scalar_one()
            checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints
                WHERE raw_file_id=:raw_id
            """), {"raw_id": second_id}).one()

        assert reading_count == 100
        assert checkpoint == (100, 0)
    finally:
        engine.dispose()


def test_duplicate_reading_with_conflicting_values_rolls_back_chunk():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        first_hash = hashlib.sha256(b"duplicate-first").hexdigest()
        second_hash = hashlib.sha256(b"duplicate-second").hexdigest()
        with engine.begin() as connection:
            first_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('first.csv', :hash, 'test', 'processing') RETURNING id
            """), {"hash": first_hash}).scalar_one()
            second_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('second.csv', :hash, 'test', 'processing') RETURNING id
            """), {"hash": second_hash}).scalar_one()
        first = _synthetic_rows(1, prefix="DUP")
        assert copy_readings_staging(
            engine, first, "test", raw_file_id=first_id, chunk_size=5000,
            file_hash=first_hash,
        ) == 1
        conflicting = [dict(first[0], flow_rate="999")]
        with pytest.raises(RuntimeError, match="conflicting values"):
            copy_readings_staging(
                engine, conflicting, "test", raw_file_id=second_id, chunk_size=5000,
                file_hash=second_hash,
            )
        with engine.connect() as connection:
            count = connection.execute(text("SELECT count(*) FROM public.readings")).scalar_one()
            second_checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints
                WHERE raw_file_id=:raw_id
            """), {"raw_id": second_id}).one()
        assert count == 1
        assert second_checkpoint == (0, 0)
    finally:
        engine.dispose()


def test_stale_worker_cannot_finalize_reclaimed_file():
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        queue = PostgresDurableQueue(engine, visibility_timeout_seconds=1)
        digest = hashlib.sha256(b"stale-finalizer-fixture").hexdigest()
        message_id = queue.register(
            f"sha256:{digest}",
            {
                "archive_path": "unused-in-direct-import-test",
                "file_name": "test_stale.csv",
                "file_hash": digest,
            },
        )
        stale_claim = queue.claim("stale-worker")
        assert stale_claim is not None
        time.sleep(1.1)
        current_claim = queue.claim("current-worker")
        assert current_claim is not None
        assert current_claim["message_id"] == message_id

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
            root = Path(directory)
            settings = Settings(
                _env_file=None,
                database_url=os.environ["DATABASE_URL"],
                raw_storage_dir=root / "archive",
                state_db=root / "worker.sqlite",
                ingestion_queue_backend="postgres",
                ingestion_lease_seconds=1,
                authorized_test_filename="test_stale.csv",
            )
            reader = UniversalFileReader(
                settings, engine, logging.getLogger("stale-test")
            )
            rows = _synthetic_rows(100, prefix="STALE")
            with pytest.raises(RuntimeError, match="queue lease was lost"):
                reader._import_rows(
                    "test_stale.csv", digest, "test", iter(rows), stale_claim
                )
            with engine.connect() as connection:
                status_after_stale = connection.execute(text("""
                    SELECT processing_status FROM public.raw_files
                    WHERE source_type='test' AND file_hash=:hash
                """), {"hash": digest}).scalar_one()
                committed_after_stale = connection.execute(text("""
                    SELECT count(*) FROM public.readings
                """)).scalar_one()
            assert status_after_stale == "processing"
            assert committed_after_stale == 0

            replayed = reader._import_rows(
                "test_stale.csv", digest, "test", iter(rows), current_claim
            )
        assert replayed == 100
        assert queue.acknowledge(message_id, current_claim["lease_token"]) is True
        with engine.connect() as connection:
            status = connection.execute(text("""
                SELECT processing_status FROM public.raw_files
                WHERE source_type='test' AND file_hash=:hash
            """), {"hash": digest}).scalar_one()
            count = connection.execute(text("SELECT count(*) FROM public.readings")).scalar_one()
            queue_state = connection.execute(text("""
                SELECT state FROM public.ingestion_outbox WHERE message_id=:message_id
            """), {"message_id": message_id}).scalar_one()
        assert (status, count, queue_state) == ("processed", 100, "done")
    finally:
        engine.dispose()


def test_100k_multichunk_checkpoint_rebuild_after_reading_deletion_and_interruption():
    _require_test_memory(500)
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        rows = _synthetic_rows(100000, prefix="REBUILD")
        digest = hashlib.sha256(b"100k-checkpoint-rebuild").hexdigest()
        with engine.begin() as connection:
            raw_id = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES ('rebuild.csv', :hash, 'test', 'processing')
                RETURNING id
            """), {"hash": digest}).scalar_one()

        assert copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=raw_id, chunk_size=5000,
            file_hash=digest, parser_version="test-csv-v1",
        ) == 100000
        with engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.readings
                WHERE raw_file_id=:raw_id
                  AND (substring(device_id from '([0-9]+)$')::integer % 10)=0
            """), {"raw_id": raw_id})
        with engine.connect() as connection:
            remaining = connection.execute(text("""
                SELECT count(*) FROM public.readings WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).scalar_one()
            old_checkpoint = connection.execute(text("""
                SELECT last_committed_row FROM public.ingestion_checkpoints
                WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).scalar_one()
        assert remaining == 90000
        assert old_checkpoint == 100000

        def interrupted_rebuild():
            yield from rows[:10000]
            raise RuntimeError("injected interruption during checkpoint reconstruction")

        with pytest.raises(RuntimeError, match="during checkpoint reconstruction"):
            copy_readings_staging(
                engine, interrupted_rebuild(), "test", raw_file_id=raw_id,
                chunk_size=5000, file_hash=digest, parser_version="test-csv-v1",
            )
        with engine.connect() as connection:
            partial_count, partial_position, partial_attributed = connection.execute(text("""
                SELECT
                    (SELECT count(*) FROM public.readings WHERE raw_file_id=:raw_id),
                    (SELECT last_committed_row FROM public.ingestion_checkpoints
                     WHERE raw_file_id=:raw_id),
                    (SELECT inserted_readings FROM public.ingestion_checkpoints
                     WHERE raw_file_id=:raw_id)
            """), {"raw_id": raw_id}).one()
        assert (partial_count, partial_position, partial_attributed) == (
            91000, 10000, 91000,
        )

        assert copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=raw_id, chunk_size=5000,
            file_hash=digest, parser_version="test-csv-v1",
        ) == 9000
        assert copy_readings_staging(
            engine, iter(rows), "test", raw_file_id=raw_id, chunk_size=5000,
            file_hash=digest, parser_version="test-csv-v1",
        ) == 0
        with engine.connect() as connection:
            final_count, checkpoint_position, attributed_count = connection.execute(text("""
                SELECT
                    (SELECT count(*) FROM public.readings WHERE raw_file_id=:raw_id),
                    (SELECT last_committed_row FROM public.ingestion_checkpoints
                     WHERE raw_file_id=:raw_id),
                    (SELECT inserted_readings FROM public.ingestion_checkpoints
                     WHERE raw_file_id=:raw_id)
            """), {"raw_id": raw_id}).one()
            identities_and_values = connection.execute(text("""
                SELECT count(*)
                FROM public.readings
                WHERE raw_file_id=:raw_id
                  AND device_id LIKE 'REBUILD_%'
                  AND flow_rate::text = total_volume::text
            """), {"raw_id": raw_id}).scalar_one()
        assert (final_count, checkpoint_position, attributed_count) == (
            100000, 100000, 100000,
        )
        assert identities_and_values == 100000
    finally:
        engine.dispose()


def test_actual_worker_recovers_partial_multichunk_file_and_acknowledges_after_commit(tmp_path):
    _require_test_memory(600)
    engine = _isolated_engine()
    try:
        _reset_isolated_tables(engine)
        filename = "test_recovery_100k.csv"
        source = tmp_path / filename
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow([
                "device_id", "timestamp", "flow_rate", "total_volume",
                "status", "flow_unit", "volume_unit",
            ])
            for index in range(100000):
                writer.writerow([
                    f"RECOVERY_{index:06d}",
                    (start + timedelta(seconds=index)).isoformat(),
                    index % 100,
                    index,
                    "U",
                    "L",
                    "m3",
                ])
        digest = hashlib.sha256(source.read_bytes()).hexdigest()

        settings = Settings(
            _env_file=None,
            database_url=os.environ["DATABASE_URL"],
            incoming_dir=tmp_path / "incoming",
            processed_dir=tmp_path / "processed",
            failed_dir=tmp_path / "failed",
            log_dir=tmp_path / "logs",
            state_db=tmp_path / "worker.sqlite",
            raw_storage_dir=tmp_path / "archive",
            ingestion_queue_db=tmp_path / "queue.sqlite",
            ingestion_queue_backend="postgres",
            ingestion_environment_id="actual-worker-recovery",
            ingestion_chunk_size=5000,
            ingestion_lease_seconds=300,
            authorized_test_filename=filename,
        )
        storage = LocalRawStorage(settings.raw_storage_dir)
        archived = storage.archive(source)
        queue = PostgresDurableQueue(engine)
        message_id = queue.register(
            f"sha256:{digest}",
            {
                "archive_path": archived["archive_path"],
                "file_name": filename,
                "file_hash": digest,
                "size_bytes": archived["size_bytes"],
            },
        )
        committed_chunks = []

        def interrupt_after_two_chunks(stage):
            if stage == "after_chunk_commit":
                committed_chunks.append(stage)
                if len(committed_chunks) == 2:
                    raise RuntimeError("injected worker interruption after two chunks")

        reader = UniversalFileReader(
            settings,
            engine,
            logging.getLogger("actual-worker-recovery"),
            failure_injector=interrupt_after_two_chunks,
        )
        with pytest.raises(RuntimeError, match="after two chunks"):
            reader.process_next()
        with engine.connect() as connection:
            partial_count = connection.execute(text("""
                SELECT count(*) FROM public.readings
                WHERE source_type='test'
            """)).scalar_one()
            partial_checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints
                WHERE file_hash=:digest
            """), {"digest": digest}).one()
            partial_file_status = connection.execute(text("""
                SELECT processing_status FROM public.raw_files
                WHERE source_type='test' AND file_hash=:digest
            """), {"digest": digest}).scalar_one()
            partial_queue_state = connection.execute(text("""
                SELECT state FROM public.ingestion_outbox
                WHERE message_id=:message_id
            """), {"message_id": message_id}).scalar_one()
        assert partial_count == 10000
        assert partial_checkpoint == (10000, 10000)
        assert partial_file_status == "processing"
        assert partial_queue_state == "ready"

        with engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM public.readings
                WHERE raw_file_id=(
                    SELECT id FROM public.raw_files WHERE file_hash=:digest
                )
                  AND (substring(device_id from '([0-9]+)$')::integer % 10)=0
            """), {"digest": digest})
            connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET available_at=now()
                WHERE message_id=:message_id AND state='ready'
            """), {"message_id": message_id})

        reader.failure_injector = None
        assert reader.process_next() is True
        assert hashlib.sha256(storage.replay(archived["archive_path"])).hexdigest() == digest
        with engine.connect() as connection:
            raw_id = connection.execute(text("""
                SELECT id FROM public.raw_files WHERE file_hash=:digest
            """), {"digest": digest}).scalar_one()
            final_count = connection.execute(text("""
                SELECT count(*) FROM public.readings WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).scalar_one()
            integrity = connection.execute(text("""
                SELECT count(*)
                FROM generate_series(0, 99999) AS expected(index)
                LEFT JOIN public.readings AS actual
                  ON actual.device_id='RECOVERY_' || lpad(expected.index::text, 6, '0')
                 AND actual.source_type='test'
                WHERE actual.id IS NULL
                   OR actual.raw_file_id <> :raw_id
                   OR actual.flow_rate <> (expected.index % 100)
                   OR actual.total_volume <> expected.index
                   OR actual.flow_unit <> 'L'
                   OR actual.volume_unit <> 'm3'
                   OR actual.status <> 'U'
            """), {"raw_id": raw_id}).scalar_one()
            duplicate_count = connection.execute(text("""
                SELECT count(*) FROM (
                    SELECT device_id, recorded_at, source_type
                    FROM public.readings WHERE raw_file_id=:raw_id
                    GROUP BY device_id, recorded_at, source_type
                    HAVING count(*) > 1
                ) AS duplicates
            """), {"raw_id": raw_id}).scalar_one()
            final_checkpoint = connection.execute(text("""
                SELECT last_committed_row, inserted_readings
                FROM public.ingestion_checkpoints WHERE raw_file_id=:raw_id
            """), {"raw_id": raw_id}).one()
            final_file_status = connection.execute(text("""
                SELECT processing_status FROM public.raw_files WHERE id=:raw_id
            """), {"raw_id": raw_id}).scalar_one()
            final_queue_state = connection.execute(text("""
                SELECT state FROM public.ingestion_outbox
                WHERE message_id=:message_id
            """), {"message_id": message_id}).scalar_one()
        assert final_count == 100000
        assert integrity == 0
        assert duplicate_count == 0
        assert final_checkpoint == (100000, 100000)
        assert final_file_status == "processed"
        assert final_queue_state == "done"
    finally:
        engine.dispose()


def test_postgres_queue_claim_ack_and_stale_ack():
    engine = _isolated_engine()
    try:
        from sqlalchemy import text
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE public.ingestion_outbox"))
        queue = PostgresDurableQueue(engine, visibility_timeout_seconds=1)
        message_id = queue.register("phase3:test:stale", {"file": "test.csv"})
        first = queue.claim("worker-a")
        assert first is not None
        assert queue.acknowledge(first["message_id"], "00000000-0000-0000-0000-000000000000") is False
        assert queue.acknowledge(first["message_id"], first["lease_token"]) is True
        assert queue.metrics()["done"] == 1

        second_id = queue.register("phase3:test:lease", {"file": "lease.csv"})
        second = queue.claim("worker-a")
        assert second is not None
        assert second["message_id"] == second_id
        time.sleep(1.2)
        reclaimed = queue.claim("worker-b")
        assert reclaimed is not None
        assert reclaimed["message_id"] == second_id
        assert queue.acknowledge(second_id, second["lease_token"]) is False
        assert queue.acknowledge(reclaimed["message_id"], reclaimed["lease_token"]) is True
    finally:
        engine.dispose()
