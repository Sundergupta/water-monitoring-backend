from __future__ import annotations

import hashlib
import json
import logging
import re
import shutil
import sqlite3
import time
import os
from collections.abc import Callable
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.config import Settings
from app.parsers.csv_parser import parse_test_csv_file
from app.parsers.ashadeep import parse_ashadeep_csv
from app.parsers.spreadsheet import parse_xlsx
from app.parsers.structured import parse_json, parse_xml
from app.parsers.universal import detect_format
from app.ingestion.local_queue import DurableLocalQueue
from app.ingestion.raw_storage import LocalRawStorage
from app.ingestion.batch_insert import copy_readings_staging
from app.ingestion.postgres_queue import PostgresDurableQueue


def detect_encoding(path: Path) -> str:
    sample = path.read_bytes()[:65536]
    if sample.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig"
    if sample.startswith(b"\xff\xfe"):
        return "utf-16"
    if sample.startswith(b"\xfe\xff"):
        return "utf-16"
    try:
        sample.decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError:
        try:
            import chardet
            result = chardet.detect(sample)
            return result["encoding"] or "utf-8"
        except Exception:
            return "utf-8"


def redact_sensitive_text(value: object) -> str:
    text = str(value)
    text = re.sub(
        r"(postgres(?:ql)?://)[^/\s@]+@",
        r"\1[redacted]@",
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(
        r"(password|passwd|pwd|secret|token|authorization)\s*[=:]\s*[^\s,;]+",
        r"\1=[redacted]",
        text,
        flags=re.IGNORECASE,
    )
    return text


class UniversalFileReader:
    def __init__(
        self,
        settings: Settings,
        engine: Engine,
        log: logging.Logger,
        failure_injector: Callable[[str], None] | None = None,
    ):
        self.settings = settings
        self.engine = engine
        self.log = log
        self.failure_injector = failure_injector
        self.stopping = False
        self._observed: dict[str, tuple[int, float, float]] = {}
        self._last_heartbeat_monotonic = 0.0
        self.raw_storage = LocalRawStorage(settings.raw_storage_dir)
        if settings.ingestion_queue_backend == "postgres":
            self.queue = PostgresDurableQueue(
                engine,
                visibility_timeout_seconds=settings.ingestion_lease_seconds,
            )
        elif settings.ingestion_queue_backend == "sqlite":
            self.queue = DurableLocalQueue(settings.ingestion_queue_db)
        else:
            raise RuntimeError("INGESTION_QUEUE_BACKEND must be sqlite or postgres")
        self.worker_id = f"python-reader-{os.getpid()}"
        self.settings.state_db.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.settings.state_db) as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS file_status (
                    file_name TEXT PRIMARY KEY,
                    file_hash TEXT,
                    format TEXT,
                    status TEXT NOT NULL,
                    error TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    first_seen_at TEXT,
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)
            connection.execute("""
                CREATE INDEX IF NOT EXISTS idx_file_status_status
                ON file_status(status)
            """)

    def run(self) -> None:
        self.settings.incoming_dir.mkdir(parents=True, exist_ok=True)
        self.settings.processed_dir.mkdir(parents=True, exist_ok=True)
        self.settings.failed_dir.mkdir(parents=True, exist_ok=True)
        self.log.info("Watching %s every %s seconds", self.settings.incoming_dir, self.settings.scan_interval_seconds)
        self._record_worker_heartbeat("running", force=True)
        try:
            while not self.stopping:
                self._record_worker_heartbeat("running")
                if self.settings.shutdown_marker.exists():
                    self.log.info("Shutdown marker observed; stopping after current scan")
                    self.stop()
                    break
                try:
                    self.scan()
                    while self.process_next():
                        pass
                except Exception as error:
                    self.log.exception("Scanner error: %s", redact_sensitive_text(error))
                for _ in range(max(1, int(self.settings.scan_interval_seconds * 10))):
                    if self.stopping:
                        break
                    time.sleep(0.1)
        finally:
            self._record_worker_heartbeat("stopped", force=True)

    def _record_worker_heartbeat(self, state: str, force: bool = False) -> None:
        if self.engine.dialect.name != "postgresql":
            return
        current = time.monotonic()
        if not force and current - self._last_heartbeat_monotonic < 30:
            return
        try:
            with self.engine.begin() as connection:
                connection.execute(text("""
                    INSERT INTO public.ingestion_worker_heartbeats AS current_heartbeat
                        (worker_id, state, started_at, last_seen_at, stopped_at)
                    VALUES (:worker_id, CAST(:state AS varchar(16)),
                            clock_timestamp(), clock_timestamp(),
                            CASE WHEN CAST(:state AS varchar(16)) = 'stopped'
                                 THEN clock_timestamp() ELSE NULL END)
                    ON CONFLICT (worker_id) DO UPDATE SET
                        state = EXCLUDED.state,
                        started_at = CASE
                            WHEN current_heartbeat.state = 'stopped'
                              OR current_heartbeat.last_seen_at
                                 < clock_timestamp() - INTERVAL '2 minutes'
                            THEN clock_timestamp()
                            ELSE current_heartbeat.started_at
                        END,
                        last_seen_at = clock_timestamp(),
                        stopped_at = CASE
                            WHEN EXCLUDED.state = 'stopped' THEN clock_timestamp()
                            ELSE NULL
                        END
                """), {"worker_id": self.worker_id, "state": state})
            self._last_heartbeat_monotonic = current
        except Exception as error:
            self.log.warning(
                "Unable to record worker heartbeat: %s",
                redact_sensitive_text(error),
            )

    def stop(self) -> None:
        self.stopping = True

    def scan(self) -> None:
        for path in sorted(self.settings.incoming_dir.iterdir(), key=lambda item: item.name.lower()):
            if not path.is_file():
                continue
            self._consider(path)

    def _signature(self, path: Path) -> tuple[int, float, float]:
        stat = path.stat()
        return stat.st_size, stat.st_mtime, stat.st_ctime

    def _consider(self, path: Path) -> None:
        allowed_name = self.settings.authorized_test_filename.strip()
        if not allowed_name or path.name != allowed_name:
            if not self._has_status(path.name, "blocked_not_authorized"):
                self._record_status(path, detect_format(path), "blocked_not_authorized")
            return
        signature = self._signature(path)
        previous = self._observed.get(path.name)
        now = time.time()
        if previous != signature:
            self._observed[path.name] = signature
            return
        if signature[0] > self.settings.max_file_bytes:
            self._mark_too_large(path)
            return
        if now - signature[1] < self.settings.stable_for_seconds:
            return
        if now - signature[2] < self.settings.stable_for_seconds:
            return
        file_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        if self._is_already_handled(path.name, file_hash):
            self._observed[path.name] = signature
            return
        try:
            archived = self.raw_storage.archive(path)
            self.queue.register(
                f"sha256:{archived['file_hash']}",
                {
                    "archive_path": archived["archive_path"],
                    "file_name": archived["file_name"],
                    "file_hash": archived["file_hash"],
                    "size_bytes": archived["size_bytes"],
                },
            )
        except Exception as error:
            self.log.warning("%s: %s", path.name, error)
            self._mark_failed(path, str(error))

    def process_next(self) -> bool:
        claimed = self.queue.claim(self.worker_id)
        if claimed is None:
            return False
        payload = claimed["payload"]
        archive_path = Path(payload.get("archive_path", ""))
        try:
            if (
                not self.settings.authorized_test_filename
                or payload.get("file_name") != self.settings.authorized_test_filename
            ):
                raise RuntimeError("Queued file is not authorized by the exact TEST filename")
            data = self.raw_storage.replay(str(archive_path))
            file_hash = hashlib.sha256(data).hexdigest()
            if file_hash != payload["file_hash"]:
                raise RuntimeError("Archived file checksum does not match queue payload")
            if not self.queue.renew(
                claimed["message_id"],
                claimed["lease_token"],
                self.settings.ingestion_lease_seconds,
            ):
                raise RuntimeError("Ingestion queue lease was lost before processing")
            self._inject_failure("before_copy")
            self._process(archive_path, self._signature(archive_path), claimed)
            self._inject_failure("after_final_commit_before_ack")
            if not self.queue.acknowledge(
                claimed["message_id"], claimed["lease_token"]
            ):
                raise RuntimeError("Ingestion queue lease was lost before acknowledgement")
        except Exception as error:
            self.log.warning(
                "%s: %s", payload.get("file_name", archive_path.name),
                redact_sensitive_text(error),
            )
            failed = self.queue.fail(
                claimed["message_id"],
                claimed["lease_token"],
                redact_sensitive_text(error),
            )
            if failed and archive_path.is_file():
                self._mark_failed(archive_path, redact_sensitive_text(error))
            raise
        return True

    def _inject_failure(self, checkpoint: str) -> None:
        if self.failure_injector:
            self.failure_injector(checkpoint)

    def _has_status(self, file_name: str, status: str) -> bool:
        with sqlite3.connect(self.settings.state_db) as connection:
            row = connection.execute(
                "SELECT status FROM file_status WHERE file_name=?",
                (file_name,),
            ).fetchone()
        return bool(row and row[0] == status)

    def _is_already_handled(self, file_name: str, file_hash: str) -> bool:
        with sqlite3.connect(self.settings.state_db) as connection:
            row = connection.execute(
                "SELECT file_hash,status FROM file_status WHERE file_name=?",
                (file_name,),
            ).fetchone()
        return bool(row and row[0] == file_hash and row[1] in {
            "processed", "registered_unsupported", "blocked_historical_authorization",
        })

    def _mark_too_large(self, path: Path) -> None:
        target = self.settings.failed_dir / path.name
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            shutil.copy2(path, target)
        self._record_status(path, detect_format(path), "failed_too_large")
        self.log.warning("[INVALID FILE] %s exceeds configured size; original kept", path.name)

    def _mark_failed(self, path: Path, error: str) -> None:
        target = self.settings.failed_dir / path.name
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            shutil.copy2(path, target)
        self._record_status(path, detect_format(path), "failed", error)
        self.log.warning("[FAILED] %s: %s", path.name, error)

    def _record_status(
        self,
        path: Path,
        file_format: str,
        status: str,
        error: str | None = None,
    ) -> None:
        try:
            file_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            file_hash = None
        with sqlite3.connect(self.settings.state_db) as connection:
            connection.execute("""
                INSERT INTO file_status
                    (file_name, file_hash, format, status, error, attempts, first_seen_at)
                VALUES (?, ?, ?, ?, ?, 1, CURRENT_TIMESTAMP)
                ON CONFLICT(file_name) DO UPDATE SET
                    file_hash=excluded.file_hash,
                    format=excluded.format,
                    status=excluded.status,
                    error=excluded.error,
                    attempts=file_status.attempts + 1,
                    updated_at=CURRENT_TIMESTAMP
            """, (path.name, file_hash, file_format, status, error))

    def _process(self, path: Path, signature: tuple[int, float, float],
                 claimed: dict | None = None) -> None:
        file_format = detect_format(path)
        if file_format == "unsupported_registered":
            self._register_only(path)
            self._record_status(path, file_format, "registered_unsupported")
            self.log.info("[REGISTERED UNSUPPORTED] %s", path.name)
            return

        if self._signature(path) != signature:
            raise RuntimeError("File changed during import")
        file_hash = hashlib.sha256(path.read_bytes()).hexdigest()

        if file_format == "test_csv":
            rows = parse_test_csv_file(
                path,
                self.settings.sensor_parameter_mappings,
            )
            source_type = "test"
        elif file_format == "ashadeep_csv":
            data = path.read_bytes()
            text = data.decode(detect_encoding(path))
            settings = self.settings
            mappings = {
                "BW 1": settings.ashadeep_device_bw1,
                "BW 2": settings.ashadeep_device_bw2,
                "BW 3": settings.ashadeep_device_bw3,
            }
            rows = parse_ashadeep_csv(
                text,
                path.name,
                settings.data_timezone,
                {key: value for key, value in mappings.items() if value},
            )
            self._record_status(path, file_format, "blocked_historical_authorization")
            self.log.warning("[BLOCKED HISTORICAL] %s: bulk historical import is not enabled", path.name)
            return
        elif file_format == "csv":
            rows = parse_test_csv_file(
                path,
                self.settings.sensor_parameter_mappings,
            )
            source_type = "live"
        elif file_format == "xlsx":
            rows = parse_xlsx(path)
            source_type = "live"
        elif file_format == "json":
            data = path.read_bytes()
            text = data.decode(detect_encoding(path))
            rows = parse_json(text)
            source_type = "live"
        elif file_format == "xml":
            data = path.read_bytes()
            text = data.decode(detect_encoding(path))
            rows = parse_xml(text)
            source_type = "live"
        else:
            self._register_only(path)
            self._record_status(path, file_format, "registered_unverified")
            self.log.info("[REGISTERED UNVERIFIED] %s", path.name)
            return

        mappings = [
            mapping.model_dump(mode="json")
            for mapping in self.settings.sensor_parameter_mappings
        ]
        mapping_digest = hashlib.sha256(
            json.dumps(mappings, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()[:12]
        inserted = self._import_rows(
            path.name,
            file_hash,
            source_type,
            rows,
            claimed,
            parser_version=f"{file_format}-parser-v2-{mapping_digest}",
        )
        if inserted is not None:
            target = self.settings.processed_dir / path.name
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                shutil.copy2(path, target)
            self._record_status(path, file_format, "processed")
            self.log.info("[IMPORTED] %s: %s row(s), format=%s", path.name, inserted, file_format)

    def _register_only(self, path: Path) -> None:
        if not self.settings.database_file_registry_enabled:
            return
        data = path.read_bytes()
        file_hash = hashlib.sha256(data).hexdigest()
        with self.engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO public.uploaded_files
                    (file_name, file_hash, extension, size_bytes, processing_status)
                VALUES (:name, :hash, :extension, :size, 'registered')
                ON CONFLICT (file_hash) DO NOTHING
            """), {
                "name": path.name,
                "hash": file_hash,
                "extension": path.suffix.lower(),
                "size": len(data),
            })

    def _import_rows(self, name: str, file_hash: str, source_type: str,
                     rows, claimed: dict | None = None,
                     parser_version: str = "1") -> int | None:
        with self.engine.begin() as connection:
            inserted_raw = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES (:name, :hash, :source, 'processing')
                ON CONFLICT (source_type, file_hash) DO NOTHING
                RETURNING id
            """), {"name": name, "hash": file_hash, "source": source_type}).first()
            if inserted_raw is None:
                existing = connection.execute(text("""
                    SELECT id, processing_status
                    FROM public.raw_files
                    WHERE source_type=:source AND file_hash=:hash
                """), {"source": source_type, "hash": file_hash}).one()
                raw_id = existing[0]
                if existing[1] == "processed":
                    self.log.info("[DUPLICATE FILE] %s; already processed", name)
                    return 0
            else:
                raw_id = inserted_raw[0]
        def renew_lease() -> bool:
            self._inject_failure("during_lease_renewal")
            self._record_worker_heartbeat("running")
            renewed = self.queue.renew(
                claimed["message_id"],
                claimed["lease_token"],
                self.settings.ingestion_lease_seconds,
            ) if claimed else True
            if renewed and claimed:
                self.queue.heartbeat(self.worker_id)
            return bool(renewed)

        inserted = copy_readings_staging(
            self.engine,
            rows,
            source_type,
            raw_file_id=raw_id,
            chunk_size=self.settings.ingestion_chunk_size,
            file_hash=file_hash,
            renew_callback=renew_lease if claimed else None,
            environment_id=self.settings.ingestion_environment_id,
            parser_version=parser_version,
            failure_injector=self.failure_injector,
            lease=(
                (claimed["message_id"], claimed["lease_token"])
                if claimed is not None
                and isinstance(self.queue, PostgresDurableQueue)
                else None
            ),
        )
        with self.engine.begin() as connection:
            if claimed and isinstance(self.queue, PostgresDurableQueue):
                lease = connection.execute(text("""
                    UPDATE public.ingestion_outbox
                    SET lease_until=clock_timestamp() + (:timeout * interval '1 second'),
                        updated_at=clock_timestamp()
                    WHERE message_id=:message_id
                      AND state='processing'
                      AND lease_token=:lease_token
                      AND lease_until > clock_timestamp()
                    RETURNING message_id
                """), {
                    "message_id": claimed["message_id"],
                    "lease_token": claimed["lease_token"],
                    "timeout": self.settings.ingestion_lease_seconds,
                }).first()
                if lease is None:
                    raise RuntimeError("Ingestion queue lease was lost before finalization")
            elif claimed and not self.queue.renew(
                claimed["message_id"],
                claimed["lease_token"],
                self.settings.ingestion_lease_seconds,
            ):
                raise RuntimeError("Ingestion queue lease was lost before finalization")
            connection.execute(text("""
                UPDATE public.raw_files
                SET processing_status='processed',
                    processed_at=clock_timestamp()
                WHERE id=:id
            """), {"id": raw_id})
        return inserted
