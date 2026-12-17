import os
import sys
import time
import tempfile
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.database import create_database_engine
from app.ingestion.postgres_queue import PostgresDurableQueue
from app.ingestion.raw_storage import LocalRawStorage
from app.parsers.csv_parser import parse_test_csv_file
from app.workers.file_reader import UniversalFileReader


def generate_csv(path: Path, count: int) -> None:
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with path.open("w", encoding="utf-8", newline="") as stream:
        stream.write("device_id,timestamp,flow_rate,total_volume,status,flow_unit,volume_unit\n")
        for index in range(count):
            timestamp = start + timedelta(seconds=index)
            stream.write(
                f"E2E_{index % 1000:04d},{timestamp.isoformat()},"
                f"{index % 100},{index},{'U' if index % 2 == 0 else 'C'},L,m3\n"
            )


def main():
    count = int(os.environ.get("E2E_ROWS", "10000"))
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise SystemExit("DATABASE_URL must point to isolated PostgreSQL")

    engine = create_database_engine(database_url, principal="ingestion_worker")
    queue = PostgresDurableQueue(engine, visibility_timeout_seconds=300)
    temporary = tempfile.TemporaryDirectory(prefix="water-monitoring-e2e-")
    root = Path(temporary.name)
    csv_path = root / f"test_e2e_{count}.csv"
    settings = Settings(
        _env_file=None,
        incoming_dir=root,
        processed_dir=root / "processed",
        failed_dir=root / "failed",
        state_db=root / "worker.db",
        raw_storage_dir=root / "archive",
        ingestion_queue_db=root / "queue.sqlite",
        ingestion_queue_backend="postgres",
    )
    logger = logging.getLogger("phase-e2e")

    try:
        generation_start = time.perf_counter()
        generate_csv(csv_path, count)
        generation_elapsed = time.perf_counter() - generation_start

        from sqlalchemy import text
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE public.readings RESTART IDENTITY CASCADE"))

        storage = LocalRawStorage(settings.raw_storage_dir)
        started = time.perf_counter()
        archived = storage.archive(csv_path)
        message_id = queue.register(
            f"sha256:{archived['file_hash']}",
            {"archive_path": archived["archive_path"], "file_name": archived["file_name"]},
        )
        claimed = queue.claim("e2e-worker")
        if claimed is None:
            raise RuntimeError("Failed to claim E2E queue message")

        reader = UniversalFileReader(settings, engine, logger)
        valid_rows = list(parse_test_csv_file(csv_path))
        inserted = reader._import_rows(
            csv_path.name,
            archived["file_hash"],
            "test",
            valid_rows,
            claimed,
        )
        acknowledged = queue.acknowledge(claimed["message_id"], claimed["lease_token"])
        elapsed = time.perf_counter() - started

        with engine.connect() as connection:
            database_count = connection.execute(
                text("SELECT count(*) FROM public.readings")
            ).scalar_one()
        print(
            f"input={count} valid={len(valid_rows)} invalid=0 duplicate=0 "
            f"inserted={inserted} database={database_count} acknowledged={acknowledged} "
            f"generation_ms={generation_elapsed * 1000:.0f} "
            f"e2e_ms={elapsed * 1000:.0f} "
            f"unique_insert_rps={inserted / elapsed:.0f}"
        )
    finally:
        engine.dispose()
        temporary.cleanup()


if __name__ == "__main__":
    main()
