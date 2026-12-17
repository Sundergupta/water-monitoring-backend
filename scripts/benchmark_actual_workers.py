from __future__ import annotations

import argparse
import csv
import hashlib
import ipaddress
import json
import logging
import queue as queue_module
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from multiprocessing import Process, Queue
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sqlalchemy import text

from app.config import Settings
from app.database import create_database_engine
from app.ingestion.postgres_queue import PostgresDurableQueue
from app.ingestion.raw_storage import LocalRawStorage
from app.workers.file_reader import UniversalFileReader, redact_sensitive_text


AUTHORIZED_FILENAME = "test_synthetic.csv"
START_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)
CRASH_EXIT_CODE = 86
SOURCE_FILES = (
    "app/config.py",
    "app/database.py",
    "app/ingestion/batch_insert.py",
    "app/ingestion/checkpoint.py",
    "app/ingestion/postgres_queue.py",
    "app/workers/file_reader.py",
    "migrations/versions/20261216_00_base_schema.py",
    "migrations/versions/20261208_01_historical_uploads.py",
    "migrations/versions/20261216_02_ingestion_durability.py",
    "migrations/versions/20261216_03_login_rate_limits.py",
    "migrations/versions/20261216_04_login_rate_limit_scopes.py",
    "migrations/versions/20261216_05_auth_tenants_monitoring.py",
    "migrations/versions/20261216_06_worker_health.py",
    "scripts/run_worker.py",
    "scripts/benchmark_actual_workers.py",
)


def _source_hashes() -> dict[str, str]:
    return {
        path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
        for path in SOURCE_FILES
    }


def _isolated_engine(database_url: str):
    parts = urlsplit(database_url)
    if (
        parts.hostname != "127.0.0.1"
        or parts.port != 55432
        or parts.path.lstrip("/") != "water_monitoring_test"
        or parts.username != "wm_test"
    ):
        raise RuntimeError("Refusing to run benchmarks outside the isolated test database")
    engine = create_database_engine(database_url, principal="trusted_service")
    identity = _read_database_identity(engine)
    return engine, identity


def _read_database_identity(engine) -> dict:
    with engine.connect() as connection:
        identity = connection.execute(text("""
            SELECT current_database(), inet_server_addr()::text,
                   inet_server_port(), current_schema(), current_user,
                   current_setting('transaction_isolation'),
                   current_setting('transaction_read_only'),
                   current_setting('statement_timeout'), pg_backend_pid()
        """)).one()
    server_address = ipaddress.ip_interface(identity[1]).ip
    if (
        identity[0] != "water_monitoring_test"
        or identity[2:5] != (5432, "public", "wm_test")
        or not (server_address.is_loopback or server_address.is_private)
        or identity[6] != "off"
        or identity[7] != "30s"
    ):
        engine.dispose()
        raise RuntimeError("Refusing to run with unexpected PostgreSQL identity or read-only state")
    return {
        "database": identity[0],
        "server": identity[1],
        "port": identity[2],
        "schema": identity[3],
        "role": identity[4],
        "isolation": identity[5],
        "read_only": identity[6],
        "statement_timeout": identity[7],
        "backend_pid": identity[8],
    }


def _apply_checkpoint_schema(engine) -> None:
    migration = ROOT / "migrations" / "isolated" / "phase5_ingestion_checkpoints.sql"
    with engine.begin() as connection:
        for statement in migration.read_text(encoding="utf-8").split(";"):
            if statement.strip():
                connection.exec_driver_sql(statement)


def _reset_synthetic_tables(engine) -> dict[str, int]:
    with engine.begin() as connection:
        connection.execute(text("""
            TRUNCATE TABLE public.readings, public.raw_files,
                public.ingestion_outbox RESTART IDENTITY CASCADE
        """))
        counts = {
            "readings": connection.execute(
                text("SELECT count(*) FROM public.readings")
            ).scalar_one(),
            "raw_files": connection.execute(
                text("SELECT count(*) FROM public.raw_files")
            ).scalar_one(),
            "queue": connection.execute(
                text("SELECT count(*) FROM public.ingestion_outbox")
            ).scalar_one(),
            "checkpoints": connection.execute(
                text("SELECT count(*) FROM public.ingestion_checkpoints")
            ).scalar_one(),
        }
    if any(counts.values()):
        raise RuntimeError(f"Synthetic table reset was not clean: {counts}")
    return counts


def _generate_files(
    root: Path,
    total_rows: int,
    file_count: int,
) -> tuple[list[dict], int]:
    if total_rows <= 0 or file_count <= 0 or total_rows % file_count:
        raise ValueError("Rows must be positive and evenly divisible by file count")
    per_file = total_rows // file_count
    inputs = []
    input_bytes = 0
    for file_index in range(file_count):
        source = root / "input" / f"source-{file_index:05d}" / AUTHORIZED_FILENAME
        source.parent.mkdir(parents=True, exist_ok=True)
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow([
                "device_id", "timestamp", "flow_rate", "total_volume",
                "status", "flow_unit", "volume_unit",
            ])
            for index in range(file_index * per_file, (file_index + 1) * per_file):
                writer.writerow([
                    f"ACTUAL_{index % 1000:04d}",
                    (START_TIME + timedelta(seconds=index)).isoformat(),
                    index % 100,
                    index,
                    "U",
                    "L",
                    "m3",
                ])
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        inputs.append({"source": source, "file_hash": digest})
        input_bytes += source.stat().st_size
    return inputs, input_bytes


def _register_files(engine, root: Path, inputs: list[dict]) -> int:
    storage = LocalRawStorage(root / "archive")
    queue = PostgresDurableQueue(engine, visibility_timeout_seconds=1)
    total = 0
    for item in inputs:
        archived = storage.archive(item["source"], AUTHORIZED_FILENAME)
        if archived["file_hash"] != item["file_hash"]:
            raise RuntimeError("Synthetic input changed while being archived")
        message_id = queue.register(
            f"sha256:{archived['file_hash']}",
            {
                "archive_path": archived["archive_path"],
                "file_name": AUTHORIZED_FILENAME,
                "file_hash": archived["file_hash"],
                "size_bytes": archived["size_bytes"],
            },
        )
        if not message_id:
            raise RuntimeError("Queue registration returned no message identifier")
        total += archived["size_bytes"]
    return total


def _windows_process_usage(processes: list[Process]) -> tuple[float, int]:
    if os.name != "nt":
        return 0.0, 0
    import ctypes
    from ctypes import wintypes

    class FILETIME(ctypes.Structure):
        _fields_ = [("low", wintypes.DWORD), ("high", wintypes.DWORD)]

    class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    kernel32 = ctypes.windll.kernel32
    psapi = ctypes.windll.psapi
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    total_cpu_seconds = 0.0
    peak_working_set = 0
    for process in processes:
        if not process.pid:
            continue
        handle = kernel32.OpenProcess(0x1000 | 0x0400, False, process.pid)
        if not handle:
            continue
        try:
            created, exited, kernel, user = FILETIME(), FILETIME(), FILETIME(), FILETIME()
            memory = PROCESS_MEMORY_COUNTERS()
            memory.cb = ctypes.sizeof(memory)
            if kernel32.GetProcessTimes(
                handle, ctypes.byref(created), ctypes.byref(exited),
                ctypes.byref(kernel), ctypes.byref(user),
            ):
                total_cpu_seconds += (
                    (kernel.high << 32) + kernel.low
                    + (user.high << 32) + user.low
                ) / 10_000_000
            if psapi.GetProcessMemoryInfo(
                handle, ctypes.byref(memory), ctypes.sizeof(memory)
            ):
                peak_working_set += int(memory.WorkingSetSize)
        finally:
            kernel32.CloseHandle(handle)
    return total_cpu_seconds, peak_working_set


def _available_memory_bytes() -> int | None:
    if os.name != "nt":
        return None
    import ctypes

    class MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    status = MEMORYSTATUSEX()
    status.dwLength = ctypes.sizeof(status)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        return None
    return int(status.ullAvailPhys)


def _assert_memory_headroom(worker_count: int) -> None:
    available = _available_memory_bytes()
    required = (256 + worker_count * 100) * 1024 * 1024
    if available is not None and available < required:
        raise RuntimeError(
            f"Insufficient RAM headroom for {worker_count} workers: "
            f"available={available // (1024 * 1024)} MiB, "
            f"required={required // (1024 * 1024)} MiB"
        )


def _worker(
    worker_number: int,
    database_url: str,
    archive_root: str,
    state_root: str,
    expected_messages: int,
    chunk_size: int,
    lease_seconds: int,
    deadline_seconds: int,
    crash_point: str | None,
    identity_queue: Queue,
) -> None:
    engine = create_database_engine(database_url, principal="ingestion_worker")
    worker_identity = _read_database_identity(engine)
    identity_queue.put({"worker": worker_number, **worker_identity})
    crash_seen = False

    def fail_at(checkpoint: str) -> None:
        nonlocal crash_seen
        if crash_point == checkpoint and not crash_seen:
            crash_seen = True
            os._exit(CRASH_EXIT_CODE)

    settings = Settings(
        _env_file=None,
        database_url=database_url,
        incoming_dir=Path(state_root) / "incoming",
        processed_dir=Path(state_root) / "processed",
        failed_dir=Path(state_root) / "failed",
        log_dir=Path(state_root) / "logs",
        state_db=Path(state_root) / f"worker-{worker_number}.sqlite",
        shutdown_marker=Path(state_root) / "stop",
        authorized_test_filename=AUTHORIZED_FILENAME,
        raw_storage_dir=Path(archive_root),
        ingestion_queue_backend="postgres",
        ingestion_chunk_size=chunk_size,
        ingestion_lease_seconds=lease_seconds,
        ingestion_environment_id="isolated-benchmark",
    )
    reader = UniversalFileReader(
        settings,
        engine,
        logging.getLogger(f"actual-worker-{worker_number}"),
        failure_injector=fail_at if crash_point else None,
    )
    deadline = time.monotonic() + deadline_seconds
    queue = reader.queue
    try:
        while time.monotonic() < deadline:
            if reader.process_next():
                continue
            if queue.metrics().get("done", 0) >= expected_messages:
                return
            time.sleep(0.02)
        raise TimeoutError("Worker timed out before all queue messages were acknowledged")
    finally:
        engine.dispose()


def _verify_rows(
    engine,
    total_rows: int,
    file_count: int,
    expected_file_hashes: list[str],
) -> dict:
    per_file = total_rows // file_count
    with engine.connect() as connection:
        actual_count = connection.execute(text("""
            SELECT count(*) FROM public.readings WHERE source_type='test'
        """)).scalar_one()
        duplicate_count = connection.execute(text("""
            SELECT count(*) FROM (
                SELECT device_id, recorded_at, source_type
                FROM public.readings
                WHERE source_type='test'
                GROUP BY device_id, recorded_at, source_type
                HAVING count(*) > 1
            ) AS duplicates
        """)).scalar_one()
        files = connection.execute(text("""
            SELECT id, file_hash, processing_status
            FROM public.raw_files
            WHERE source_type='test'
            ORDER BY file_hash
        """)).all()
        done_count = connection.execute(text("""
            SELECT count(*) FROM public.ingestion_outbox WHERE state='done'
        """)).scalar_one()
        checkpoint_rows = connection.execute(text("""
            SELECT count(*), COALESCE(sum(inserted_readings), 0),
                   COALESCE(min(last_committed_row), 0),
                   COALESCE(max(last_committed_row), 0)
            FROM public.ingestion_checkpoints
            WHERE environment_id='isolated-benchmark'
              AND source_type='test'
              AND parser_version='test_csv-parser-v1'
        """)).one()
        db_size = connection.execute(text("""
            SELECT pg_database_size(current_database())
        """)).scalar_one()
        reading_cursor = connection.execution_options(stream_results=True).execute(text("""
            SELECT r.device_id, r.recorded_at, r.flow_rate, r.total_volume,
                   r.flow_unit, r.volume_unit, r.status, rf.file_hash
            FROM public.readings AS r
            JOIN public.raw_files AS rf ON rf.id=r.raw_file_id
            WHERE r.source_type='test'
            ORDER BY r.recorded_at, r.device_id
        """))
        actual_iter = iter(reading_cursor)
        mismatch_count = 0
        missing_count = 0
        extra_count = 0
        for index in range(total_rows):
            try:
                actual = next(actual_iter)
            except StopIteration:
                missing_count += total_rows - index
                break
            file_index = index // per_file
            expected_hash = (
                expected_file_hashes[file_index]
                if file_index < len(expected_file_hashes)
                else None
            )
            expected_time = START_TIME + timedelta(seconds=index)
            if (
                actual.device_id != f"ACTUAL_{index % 1000:04d}"
                or actual.recorded_at != expected_time
                or actual.flow_rate != Decimal(index % 100)
                or actual.total_volume != Decimal(index)
                or actual.flow_unit != "L"
                or actual.volume_unit != "m3"
                or actual.status != "U"
                or actual.file_hash != expected_hash
            ):
                mismatch_count += 1
        for _ in actual_iter:
            extra_count += 1
    completed_files = sum(1 for _, _, status in files if status == "processed")
    return {
        "independent_reading_count": actual_count,
        "completed_raw_files": completed_files,
        "raw_file_count": len(files),
        "acknowledged_messages": done_count,
        "checkpoint_count": int(checkpoint_rows[0]),
        "checkpoint_inserted_readings": int(checkpoint_rows[1]),
        "checkpoint_min_committed_row": int(checkpoint_rows[2]),
        "checkpoint_max_committed_row": int(checkpoint_rows[3]),
        "duplicate_readings": duplicate_count,
        "missing_readings": missing_count,
        "unexpected_readings": extra_count,
        "identity_or_value_mismatches": mismatch_count,
        "database_size_bytes": db_size,
    }


def _launch_workers(
    worker_count: int,
    database_url: str,
    root: Path,
    expected_messages: int,
    chunk_size: int,
    lease_seconds: int,
    deadline_seconds: int,
    crash_point: str | None = None,
) -> tuple[list[Process], float, float, int, int, list[dict]]:
    _assert_memory_headroom(worker_count)
    identity_queue = Queue()
    processes = [
        Process(
            target=_worker,
            args=(
                index,
                database_url,
                str(root / "archive"),
                str(root),
                expected_messages,
                chunk_size,
                lease_seconds,
                deadline_seconds,
                crash_point if index == 0 else None,
                identity_queue,
            ),
        )
        for index in range(worker_count)
    ]
    started = time.perf_counter()
    for process in processes:
        process.start()
    peak_connections = 0
    engine, expected_identity = _isolated_engine(database_url)
    cpu_seconds = 0.0
    peak_ram = 0
    worker_identities = []
    try:
        while any(process.is_alive() for process in processes):
            for process in processes:
                process.join(timeout=0)
            while True:
                try:
                    worker_identities.append(identity_queue.get_nowait())
                except queue_module.Empty:
                    break
            current_cpu, current_ram = _windows_process_usage(processes)
            cpu_seconds = max(cpu_seconds, current_cpu)
            peak_ram = max(peak_ram, current_ram)
            with engine.connect() as connection:
                active = connection.execute(text("""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE datname=current_database() AND usename=current_user
                """)).scalar_one()
            peak_connections = max(peak_connections, active)
            available_memory = _available_memory_bytes()
            if available_memory is not None and available_memory < 256 * 1024 * 1024:
                for process in processes:
                    if process.is_alive():
                        process.terminate()
                for process in processes:
                    process.join(timeout=5)
                raise RuntimeError(
                    "Stopped worker group after available physical memory fell below 256 MiB"
                )
            if time.perf_counter() - started > deadline_seconds:
                for process in processes:
                    if process.is_alive():
                        process.terminate()
                for process in processes:
                    process.join(timeout=5)
                raise TimeoutError("Worker process group exceeded its deadline")
            time.sleep(0.05)
        elapsed = time.perf_counter() - started
    finally:
        engine.dispose()
        while True:
            try:
                worker_identities.append(identity_queue.get_nowait())
            except queue_module.Empty:
                break
        identity_queue.close()
        identity_queue.join_thread()
    expected_worker_identity = {
        key: value for key, value in expected_identity.items()
        if key != "backend_pid"
    }
    if len(worker_identities) != worker_count or any(
        any(item.get(key) != value for key, value in expected_worker_identity.items())
        for item in worker_identities
    ):
        raise RuntimeError(f"Child worker database identity mismatch: {worker_identities}")
    return (
        processes,
        elapsed,
        cpu_seconds,
        peak_ram,
        peak_connections,
        sorted(worker_identities, key=lambda item: item["worker"]),
    )


def _run_reconciliation(
    database_url: str,
    worker_count: int,
    repetition: int,
    rows: int,
    file_count: int,
    chunk_size: int,
    deadline_seconds: int,
) -> dict:
    engine, identity = _isolated_engine(database_url)
    try:
        _apply_checkpoint_schema(engine)
        initial = _reset_synthetic_tables(engine)
        with tempfile.TemporaryDirectory(prefix="watermonitor-worker-run-") as directory:
            root = Path(directory)
            inputs, input_bytes = _generate_files(root, rows, file_count)
            archive_bytes = _register_files(engine, root, inputs)
            with engine.connect() as connection:
                queue_ready = connection.execute(text("""
                    SELECT count(*) FROM public.ingestion_outbox WHERE state='ready'
                """)).scalar_one()
                initial_readings = connection.execute(
                    text("SELECT count(*) FROM public.readings")
                ).scalar_one()
            if queue_ready != file_count or initial_readings != 0:
                raise RuntimeError("Synthetic test environment was not clean before processing")

            (
                processes, elapsed, cpu_seconds, peak_ram, peak_connections,
                worker_identities,
            ) = _launch_workers(
                worker_count,
                database_url,
                root,
                file_count,
                chunk_size,
                300,
                deadline_seconds,
            )
            exit_codes = [process.exitcode for process in processes]
            if any(code != 0 for code in exit_codes):
                raise RuntimeError(f"Worker failures: exit_codes={exit_codes}")
            reconciliation = _verify_rows(
                engine,
                rows,
                file_count,
                [item["file_hash"] for item in inputs],
            )
            expected_file_rows = rows // file_count
            if (
                reconciliation["independent_reading_count"] != rows
                or reconciliation["completed_raw_files"] != file_count
                or reconciliation["raw_file_count"] != file_count
                or reconciliation["acknowledged_messages"] != file_count
                or reconciliation["checkpoint_count"] != file_count
                or reconciliation["checkpoint_inserted_readings"] != rows
                or reconciliation["checkpoint_min_committed_row"] != expected_file_rows
                or reconciliation["checkpoint_max_committed_row"] != expected_file_rows
                or reconciliation["duplicate_readings"] != 0
                or reconciliation["missing_readings"] != 0
                or reconciliation["unexpected_readings"] != 0
                or reconciliation["identity_or_value_mismatches"] != 0
            ):
                raise RuntimeError(f"Worker data reconciliation failed: {reconciliation}")
            return {
                "kind": "concurrency",
                "workers": worker_count,
                "repetition": repetition,
                "expected_readings": rows,
                "valid_readings": rows,
                "elapsed_seconds": elapsed,
                "throughput_readings_per_second": rows / elapsed,
                "worker_cpu_seconds": cpu_seconds,
                "peak_worker_working_set_bytes": peak_ram,
                "peak_database_connections": peak_connections,
                "input_csv_bytes": input_bytes,
                "raw_archive_bytes": archive_bytes,
                "database_identity": identity,
                "worker_database_identities": worker_identities,
                "initial_counts": initial,
                "worker_exit_codes": exit_codes,
                "worker_exceptions": 0,
                **reconciliation,
            }
    finally:
        engine.dispose()


def _run_crash_case(
    database_url: str,
    crash_point: str,
    rows: int,
    chunk_size: int,
    deadline_seconds: int,
) -> dict:
    engine, identity = _isolated_engine(database_url)
    try:
        _apply_checkpoint_schema(engine)
        initial = _reset_synthetic_tables(engine)
        with tempfile.TemporaryDirectory(prefix="watermonitor-crash-run-") as directory:
            root = Path(directory)
            inputs, input_bytes = _generate_files(root, rows, 1)
            archive_bytes = _register_files(engine, root, inputs)
            crash_processes, _, _, _, _, crashed_worker_identities = _launch_workers(
                1, database_url, root, 1, chunk_size, 1, deadline_seconds, crash_point,
            )
            crash_exit = crash_processes[0].exitcode
            if crash_exit != CRASH_EXIT_CODE:
                raise RuntimeError(
                    f"Expected injected crash {CRASH_EXIT_CODE} at {crash_point}; got {crash_exit}"
                )
            (
                recovery, elapsed, cpu_seconds, peak_ram, peak_connections,
                recovery_worker_identities,
            ) = _launch_workers(
                1, database_url, root, 1, chunk_size, 1, deadline_seconds,
            )
            exit_codes = [process.exitcode for process in recovery]
            if any(code != 0 for code in exit_codes):
                raise RuntimeError(f"Recovery worker failed: exit_codes={exit_codes}")
            reconciliation = _verify_rows(
                engine, rows, 1, [item["file_hash"] for item in inputs]
            )
            if (
                reconciliation["independent_reading_count"] != rows
                or reconciliation["completed_raw_files"] != 1
                or reconciliation["raw_file_count"] != 1
                or reconciliation["acknowledged_messages"] != 1
                or reconciliation["checkpoint_count"] != 1
                or reconciliation["checkpoint_inserted_readings"] != rows
                or reconciliation["duplicate_readings"] != 0
                or reconciliation["missing_readings"] != 0
                or reconciliation["unexpected_readings"] != 0
                or reconciliation["identity_or_value_mismatches"] != 0
            ):
                raise RuntimeError(f"Crash recovery reconciliation failed: {reconciliation}")
            return {
                "kind": "crash_recovery",
                "crash_point": crash_point,
                "expected_readings": rows,
                "crash_exit_code": crash_exit,
                "recovery_worker_exit_codes": exit_codes,
                "elapsed_seconds": elapsed,
                "throughput_readings_per_second": rows / elapsed,
                "worker_cpu_seconds": cpu_seconds,
                "peak_worker_working_set_bytes": peak_ram,
                "peak_database_connections": peak_connections,
                "input_csv_bytes": input_bytes,
                "raw_archive_bytes": archive_bytes,
                "database_identity": identity,
                "crashed_worker_database_identities": crashed_worker_identities,
                "recovery_worker_database_identities": recovery_worker_identities,
                "initial_counts": initial,
                **reconciliation,
            }
    finally:
        engine.dispose()


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", default="1,2,4")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--files", type=int, default=100)
    parser.add_argument("--chunk-size", type=int, choices=(5000, 10000, 25000, 50000), default=5000)
    parser.add_argument("--deadline-seconds", type=int, default=1800)
    parser.add_argument("--crash-rows", type=int, default=100000)
    parser.add_argument(
        "--crash-points",
        default="before_copy,during_copy,after_chunk_commit,"
                "after_final_commit_before_ack,during_lease_renewal",
    )
    parser.add_argument("--skip-crashes", action="store_true")
    parser.add_argument("--skip-million", action="store_true")
    parser.add_argument("--results", type=Path, default=ROOT / "data" / "transaction_benchmark_results.json")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    database_url = os.environ.get("DATABASE_URL", "")
    engine, identity = _isolated_engine(database_url)
    _apply_checkpoint_schema(engine)
    engine.dispose()
    results = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_sha256": _source_hashes(),
        "database_identity": identity,
        "baseline": {
            "statement_timeout_ms": 30000,
            "production_database_touched": False,
        },
        "runs": [],
    }

    def save_results() -> None:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        temporary = args.results.with_suffix(args.results.suffix + ".tmp")
        temporary.write_text(
            json.dumps(results, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, args.results)

    def record_run(kind: str, run_callable) -> None:
        try:
            run = run_callable()
        except Exception as error:
            results["runs"].append({
                "kind": kind,
                "status": "failed",
                "error_type": type(error).__name__,
                "error": redact_sensitive_text(error),
                "source_sha256": results["source_sha256"],
            })
            save_results()
            raise
        run["source_sha256"] = results["source_sha256"]
        results["runs"].append(run)
        save_results()
        print(json.dumps(run, sort_keys=True))

    def run_concurrency(count: int, repetition: int) -> dict:
        _assert_memory_headroom(count)
        return _run_reconciliation(
            database_url, count, repetition, args.rows, args.files,
            args.chunk_size, args.deadline_seconds,
        )

    worker_counts = [int(value) for value in args.workers.split(",")]
    for count in worker_counts:
        if count not in {1, 2, 4}:
            raise ValueError("Only 1, 2, or 4 worker processes are supported")
        for repetition in range(1, args.repetitions + 1):
            record_run(
                "concurrency",
                lambda count=count, repetition=repetition:
                    run_concurrency(count, repetition),
            )

    if not args.skip_crashes:
        small_crash_rows = max(args.files, min(args.rows, args.chunk_size * 2))
        allowed_crash_points = {
            "before_copy",
            "during_copy",
            "after_chunk_commit",
            "after_final_commit_before_ack",
            "during_lease_renewal",
        }
        crash_points = args.crash_points.split(",")
        if not crash_points or any(point not in allowed_crash_points for point in crash_points):
            raise ValueError("Unsupported crash point")
        for point in crash_points:
            record_run(
                "crash_recovery",
                lambda point=point: _run_crash_case(
                    database_url,
                    point,
                    args.crash_rows
                    if point == "after_chunk_commit"
                    else small_crash_rows,
                    args.chunk_size,
                    args.deadline_seconds,
                ),
            )

    if not args.skip_million:
        def run_million():
            result = _run_reconciliation(
                database_url, 1, 1, 1_000_000, 100,
                args.chunk_size, args.deadline_seconds,
            )
            result["kind"] = "one_million"
            return result
        record_run(
            "one_million",
            run_million,
        )

    save_results()
    print(f"results_saved={args.results}")


if __name__ == "__main__":
    main()
