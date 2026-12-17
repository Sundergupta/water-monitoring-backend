import argparse
import os
import time
import sys
from pathlib import Path
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sqlalchemy import text

from app.database import create_database_engine
from app.ingestion.batch_insert import copy_readings_staging


def generate_rows(count: int, duplicate_ratio: float = 0.0):
    unique_count = int(count * (1.0 - duplicate_ratio))
    rows = []
    for index in range(count):
        source_index = index if index < unique_count else index % max(1, unique_count)
        timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=source_index)
        rows.append({
            "device_id": f"SYNTH_{source_index % 1000:04d}",
            "timestamp": timestamp.isoformat(),
            "flow_rate": str(source_index % 100),
            "total_volume": str(source_index),
            "flow_unit": "L",
            "volume_unit": "m3",
            "status": "U",
        })
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--duplicates", type=float, default=0.0)
    parser.add_argument("--chunk-size", type=int, default=50000)
    args = parser.parse_args()

    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise SystemExit("DATABASE_URL is required and must point to isolated test PostgreSQL")
    engine = create_database_engine(database_url, principal="trusted_service")
    try:
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE public.readings RESTART IDENTITY CASCADE"))
        rows = generate_rows(args.rows, args.duplicates)
        started = time.perf_counter()
        inserted = copy_readings_staging(
            engine,
            iter(rows),
            "test",
            chunk_size=args.chunk_size,
        )
        elapsed = time.perf_counter() - started
        with engine.connect() as connection:
            database_count = connection.execute(text("SELECT count(*) FROM public.readings")).scalar_one()
        print(
            f"input={args.rows} valid={args.rows} inserted={inserted} "
            f"database={database_count} elapsed_ms={elapsed * 1000:.0f} "
            f"unique_insert_rps={inserted / elapsed:.0f}"
        )
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
