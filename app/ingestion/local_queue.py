from __future__ import annotations

import json
import random
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any


class DurableLocalQueue:
    def __init__(self, db_path: Path, visibility_timeout_seconds: int = 300):
        self.db_path = db_path
        self.visibility_timeout_seconds = visibility_timeout_seconds
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.db_path) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=FULL")
            cursor = connection.execute("""
                CREATE TABLE IF NOT EXISTS ingestion_queue (
                    message_id TEXT PRIMARY KEY,
                    dedupe_key TEXT NOT NULL UNIQUE,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    available_at REAL NOT NULL,
                    lease_owner TEXT,
                    lease_token TEXT,
                    lease_until REAL,
                    error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
            """)
            connection.execute(
                "CREATE INDEX IF NOT EXISTS ingestion_queue_ready_idx "
                "ON ingestion_queue(state, available_at)"
            )

    def register(self, dedupe_key: str, payload: dict[str, Any]) -> str:
        message_id = str(uuid.uuid4())
        now = time.time()
        with sqlite3.connect(self.db_path) as connection:
            connection.execute("PRAGMA synchronous=FULL")
            cursor = connection.execute("""
                INSERT INTO ingestion_queue
                    (message_id,dedupe_key,payload,state,attempts,available_at,created_at,updated_at)
                VALUES (?,?,?,?,0,?,?,?)
                ON CONFLICT(dedupe_key) DO NOTHING
            """, (message_id, dedupe_key, json.dumps(payload, sort_keys=True),
                  "ready", now, now, now))
            if cursor.rowcount:
                return message_id
            row = connection.execute(
                "SELECT message_id FROM ingestion_queue WHERE dedupe_key=?",
                (dedupe_key,),
            ).fetchone()
            return str(row[0])

    def claim(self, worker_id: str) -> dict[str, Any] | None:
        now = time.time()
        lease_token = str(uuid.uuid4())
        with sqlite3.connect(self.db_path) as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute("""
                UPDATE ingestion_queue
                SET state='ready',
                    lease_owner=NULL,
                    lease_until=NULL
                WHERE state='processing'
                  AND (lease_until IS NULL OR lease_until <= ?)
            """, (now,))
            row = connection.execute("""
                SELECT message_id,dedupe_key,payload,attempts
                FROM ingestion_queue
                WHERE state='ready' AND available_at <= ?
                ORDER BY available_at, created_at
                LIMIT 1
            """, (now,)).fetchone()
            if row is None:
                connection.commit()
                return None
            message_id, dedupe_key, payload, attempts = row
            connection.execute("""
                UPDATE ingestion_queue
                SET state='processing',
                    lease_owner=?,
                    lease_token=?,
                    lease_until=?,
                    attempts=attempts+1,
                    updated_at=?
                WHERE message_id=? AND state='ready'
            """, (worker_id, lease_token, now + self.visibility_timeout_seconds, now, message_id))
            connection.commit()
            return {
                "message_id": message_id,
                "dedupe_key": dedupe_key,
                "payload": json.loads(payload),
                "attempts": attempts + 1,
                "lease_token": lease_token,
            }

    def acknowledge(self, message_id: str, lease_token: str) -> bool:
        now = time.time()
        with sqlite3.connect(self.db_path) as connection:
            cursor = connection.execute("""
                UPDATE ingestion_queue
                SET state='done', lease_owner=NULL, lease_token=NULL, lease_until=NULL,
                    error=NULL, updated_at=?
                WHERE message_id=? AND state='processing'
                  AND lease_token=? AND lease_until>?
            """, (now, message_id, lease_token, now))
            return cursor.rowcount == 1

    def fail(self, message_id: str, lease_token: str, error: str, max_attempts: int = 8) -> bool:
        now = time.time()
        with sqlite3.connect(self.db_path) as connection:
            row = connection.execute(
                "SELECT attempts FROM ingestion_queue WHERE message_id=? "
                "AND state='processing' AND lease_token=?",
                (message_id, lease_token),
            ).fetchone()
            if row is None:
                return False
            attempts = int(row[0]) if row else 1
            if attempts >= max_attempts:
                state = "dead_letter"
                delay = 0
            else:
                state = "ready"
                exponent = min(attempts - 1, 10)
                delay = min(300.0, (2 ** exponent) + random.uniform(0, 1))
            cursor = connection.execute("""
                UPDATE ingestion_queue
                SET state=?, available_at=?, lease_owner=NULL, lease_token=NULL, lease_until=NULL,
                    error=?, updated_at=?
                WHERE message_id=? AND state='processing' AND lease_token=?
            """, (state, now + delay, error[:2000], now, message_id, lease_token))
            return cursor.rowcount == 1

    def replay(self, message_id: str) -> bool:
        now = time.time()
        with sqlite3.connect(self.db_path) as connection:
            cursor = connection.execute("""
                UPDATE ingestion_queue
                SET state='ready', attempts=0, available_at=?,
                    lease_owner=NULL, lease_until=NULL, error=NULL, updated_at=?
                WHERE message_id=? AND state='dead_letter'
            """, (now, now, message_id))
            return cursor.rowcount == 1

    def renew(self, message_id: str, lease_token: str,
              additional_seconds: int | None = None) -> bool:
        now = time.time()
        timeout = additional_seconds or self.visibility_timeout_seconds
        with sqlite3.connect(self.db_path) as connection:
            cursor = connection.execute("""
                UPDATE ingestion_queue
                SET lease_until=?, updated_at=?
                WHERE message_id=? AND state='processing'
                  AND lease_token=? AND lease_until>?
            """, (now + timeout, now, message_id, lease_token, now))
            return cursor.rowcount == 1

    def heartbeat(self, worker_id: str) -> None:
        now = time.time()
        with sqlite3.connect(self.db_path) as connection:
            connection.execute("""
                UPDATE ingestion_queue SET updated_at=?
                WHERE lease_owner=? AND state='processing'
            """, (now, worker_id))

    def metrics(self) -> dict[str, int]:
        with sqlite3.connect(self.db_path) as connection:
            rows = connection.execute("""
                SELECT state, count(*) FROM ingestion_queue GROUP BY state
            """).fetchall()
        result = {state: count for state, count in rows}
        return {
            "ready": result.get("ready", 0),
            "processing": result.get("processing", 0),
            "dead_letter": result.get("dead_letter", 0),
            "done": result.get("done", 0),
            "total": sum(result.values()),
        }
