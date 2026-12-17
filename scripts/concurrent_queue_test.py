import os
import sys
import time
from multiprocessing import Process

ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, ROOT)

from app.database import create_database_engine
from app.ingestion.postgres_queue import PostgresDurableQueue


def worker(worker_number: int, stop_after_seconds: float):
    engine = create_database_engine(os.environ["DATABASE_URL"])
    queue = PostgresDurableQueue(engine, visibility_timeout_seconds=30)
    deadline = time.monotonic() + stop_after_seconds
    processed = 0
    try:
        while time.monotonic() < deadline:
            claim = queue.claim(f"worker-{worker_number}")
            if claim is None:
                time.sleep(0.02)
                continue
            queue.acknowledge(claim["message_id"], claim["lease_token"])
            processed += 1
    finally:
        engine.dispose()
    print(processed)


def main():
    workers = int(os.environ.get("QUEUE_WORKERS", "1"))
    duration = float(os.environ.get("QUEUE_TEST_SECONDS", "5"))
    processes = [
        Process(target=worker, args=(index, duration))
        for index in range(workers)
    ]
    for process in processes:
        process.start()
    started = time.perf_counter()
    for process in processes:
        process.join(60)
        if process.exitcode != 0:
            raise SystemExit(f"Worker process failed: {process.exitcode}")
    elapsed = time.perf_counter() - started
    print(f"workers={workers} elapsed_ms={elapsed * 1000:.0f}")


if __name__ == "__main__":
    main()
