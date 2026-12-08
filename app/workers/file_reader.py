from __future__ import annotations

import hashlib
import logging
import shutil
import sqlite3
import time
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.config import Settings
from app.parsers.csv_parser import parse_test_csv
from app.parsers.ashadeep import parse_ashadeep_csv
from app.parsers.spreadsheet import parse_xlsx
from app.parsers.structured import parse_json, parse_xml
from app.parsers.universal import detect_format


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


class UniversalFileReader:
    def __init__(self, settings: Settings, engine: Engine, log: logging.Logger):
        self.settings = settings
        self.engine = engine
        self.log = log
        self.stopping = False
        self._observed: dict[str, tuple[int, float, float]] = {}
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
        while not self.stopping:
            if self.settings.shutdown_marker.exists():
                self.log.info("Shutdown marker observed; stopping after current scan")
                self.stop()
                break
            try:
                self.scan()
            except Exception as error:
                self.log.exception("Scanner error: %s", error)
            for _ in range(max(1, int(self.settings.scan_interval_seconds * 10))):
                if self.stopping:
                    break
                time.sleep(0.1)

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
            self._process(path, signature)
        except Exception as error:
            self.log.warning("%s: %s", path.name, error)
            self._mark_failed(path, str(error))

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
        if not target.exists():
            shutil.copy2(path, target)
        self._record_status(path, detect_format(path), "failed_too_large")
        self.log.warning("[INVALID FILE] %s exceeds configured size; original kept", path.name)

    def _mark_failed(self, path: Path, error: str) -> None:
        target = self.settings.failed_dir / path.name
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

    def _process(self, path: Path, signature: tuple[int, float, float]) -> None:
        file_format = detect_format(path)
        if file_format == "unsupported_registered":
            self._register_only(path)
            self._record_status(path, file_format, "registered_unsupported")
            self.log.info("[REGISTERED UNSUPPORTED] %s", path.name)
            return

        data = path.read_bytes()
        if self._signature(path) != signature:
            raise RuntimeError("File changed during import")
        file_hash = hashlib.sha256(data).hexdigest()

        if file_format == "test_csv":
            text = data.decode(detect_encoding(path))
            rows = parse_test_csv(text)
            source_type = "test"
        elif file_format == "ashadeep_csv":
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
            text = data.decode(detect_encoding(path))
            rows = parse_test_csv(text)
            source_type = "live"
        elif file_format == "xlsx":
            rows = parse_xlsx(path)
            source_type = "live"
        elif file_format == "json":
            text = data.decode(detect_encoding(path))
            rows = parse_json(text)
            source_type = "live"
        elif file_format == "xml":
            text = data.decode(detect_encoding(path))
            rows = parse_xml(text)
            source_type = "live"
        else:
            self._register_only(path)
            self._record_status(path, file_format, "registered_unverified")
            self.log.info("[REGISTERED UNVERIFIED] %s", path.name)
            return

        inserted = self._import_rows(path.name, file_hash, source_type, rows)
        if inserted is not None:
            target = self.settings.processed_dir / path.name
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

    def _import_rows(self, name: str, file_hash: str, source_type: str, rows: list[dict]) -> int | None:
        with self.engine.begin() as connection:
            raw = connection.execute(text("""
                INSERT INTO public.raw_files
                    (file_name, file_hash, source_type, processing_status)
                VALUES (:name, :hash, :source, 'processing')
                ON CONFLICT (source_type, file_hash) DO NOTHING
                RETURNING id
            """), {"name": name, "hash": file_hash, "source": source_type})
            row = raw.first()
            if row is None:
                self.log.info("[DUPLICATE FILE] %s; already recorded", name)
                return 0
            raw_id = row[0]
            inserted = 0
            for reading in rows:
                connection.execute(text("""
                    INSERT INTO public.devices (device_id, device_name)
                    VALUES (:id, :name)
                    ON CONFLICT (device_id) DO NOTHING
                """), {"id": reading["device_id"], "name": reading["device_id"].replace("_", " ")})
                result = connection.execute(text("""
                    INSERT INTO public.readings
                        (device_id, recorded_at, flow_rate, total_volume, flow_unit,
                         volume_unit, status, source_type, raw_file_id)
                    VALUES
                        (:device_id, CAST(:recorded_at AS timestamptz), :flow_rate,
                         :total_volume, :flow_unit, :volume_unit, :status,
                         :source_type, :raw_file_id)
                    ON CONFLICT (device_id, recorded_at, source_type) DO NOTHING
                """), {
                    "device_id": reading["device_id"],
                    "recorded_at": reading["timestamp"],
                    "flow_rate": reading["flow_rate"],
                    "total_volume": reading["total_volume"],
                    "flow_unit": reading["flow_unit"],
                    "volume_unit": reading["volume_unit"],
                    "status": reading["status"],
                    "source_type": source_type,
                    "raw_file_id": raw_id,
                })
                inserted += result.rowcount
            connection.execute(text("""
                UPDATE public.raw_files
                SET processing_status='processed'
                WHERE id=:id
            """), {"id": raw_id})
        return inserted
