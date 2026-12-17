from __future__ import annotations

import json
import random
import uuid
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine


class PostgresDurableQueue:
    def __init__(self, engine: Engine, visibility_timeout_seconds: int = 300):
        self.engine = engine
        self.visibility_timeout_seconds = visibility_timeout_seconds

    def register(self, dedupe_key: str, payload: dict[str, Any]) -> str:
        message_id = str(uuid.uuid4())
        with self.engine.begin() as connection:
            result = connection.execute(text("""
                INSERT INTO public.ingestion_outbox
                    (message_id, dedupe_key, payload, state, attempts, available_at)
                VALUES (:message_id, :dedupe_key, CAST(:payload AS jsonb),
                        'ready', 0, now())
                ON CONFLICT (dedupe_key) DO NOTHING
                RETURNING message_id
            """), {
                "message_id": message_id,
                "dedupe_key": dedupe_key,
                "payload": json.dumps(payload, sort_keys=True),
            })
            row = result.first()
            if row:
                return str(row[0])
            existing = connection.execute(text("""
                SELECT message_id FROM public.ingestion_outbox
                WHERE dedupe_key=:dedupe_key
            """), {"dedupe_key": dedupe_key}).scalar_one()
            return str(existing)

    def claim(self, worker_id: str) -> dict[str, Any] | None:
        lease_token = str(uuid.uuid4())
        with self.engine.begin() as connection:
            connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET state='ready', lease_owner=NULL, lease_token=NULL, lease_until=NULL
                WHERE state='processing'
                  AND (lease_until IS NULL OR lease_until <= clock_timestamp())
            """))
            row = connection.execute(text("""
                WITH candidate AS (
                    SELECT id
                    FROM public.ingestion_outbox
                    WHERE state='ready' AND available_at <= clock_timestamp()
                    ORDER BY available_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE public.ingestion_outbox o
                SET state='processing',
                    lease_owner=:worker_id,
                    lease_token=:lease_token,
                    lease_until=clock_timestamp() + (:timeout * interval '1 second'),
                    attempts=attempts+1,
                    updated_at=clock_timestamp()
                FROM candidate
                WHERE o.id=candidate.id
                RETURNING o.message_id,o.dedupe_key,o.payload,o.attempts
            """), {
                "worker_id": worker_id,
                "lease_token": lease_token,
                "timeout": self.visibility_timeout_seconds,
            }).mappings().first()
            if row is None:
                return None
            return {
                "message_id": str(row["message_id"]),
                "dedupe_key": row["dedupe_key"],
                "payload": dict(row["payload"]),
                "attempts": row["attempts"],
                "lease_token": lease_token,
            }

    def acknowledge(self, message_id: str, lease_token: str) -> bool:
        with self.engine.begin() as connection:
            result = connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET state='done', lease_owner=NULL, lease_token=NULL,
                    lease_until=NULL, updated_at=clock_timestamp()
                WHERE message_id=:message_id
                  AND state='processing'
                  AND lease_token=:lease_token
                  AND lease_until > clock_timestamp()
            """), {"message_id": message_id, "lease_token": lease_token})
            return result.rowcount == 1

    def fail(self, message_id: str, lease_token: str, error: str,
             max_attempts: int = 8) -> bool:
        with self.engine.begin() as connection:
            row = connection.execute(text("""
                SELECT attempts
                FROM public.ingestion_outbox
                WHERE message_id=:message_id
                  AND state='processing'
                  AND lease_token=:lease_token
                  AND lease_until > clock_timestamp()
            """), {"message_id": message_id, "lease_token": lease_token}).scalar_one_or_none()
            if row is None:
                return False
            attempts = int(row)
            if attempts >= max_attempts:
                state = "dead_letter"
                delay_seconds = 0
            else:
                state = "ready"
                exponent = min(attempts - 1, 10)
                delay_seconds = min(300.0, (2 ** exponent) + random.uniform(0.0, 1.0))
            result = connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET state=:state,
                    available_at=now() + (:delay * interval '1 second'),
                    lease_owner=NULL, lease_token=NULL, lease_until=NULL,
                    error=:error, updated_at=clock_timestamp()
                WHERE message_id=:message_id
                  AND state='processing'
                  AND lease_token=:lease_token
                  AND lease_until > clock_timestamp()
            """), {
                "state": state,
                "delay": delay_seconds,
                "error": error[:2000],
                "message_id": message_id,
                "lease_token": lease_token,
            })
            return result.rowcount == 1

    def replay(self, message_id: str) -> bool:
        with self.engine.begin() as connection:
            result = connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET                 state='ready', attempts=0, available_at=clock_timestamp(),
                    lease_owner=NULL, lease_token=NULL, lease_until=NULL,
                    error=NULL, updated_at=now()
                WHERE message_id=:message_id AND state='dead_letter'
            """), {"message_id": message_id})
            return result.rowcount == 1

    def renew(self, message_id: str, lease_token: str,
              additional_seconds: int | None = None) -> bool:
        timeout = additional_seconds or self.visibility_timeout_seconds
        with self.engine.begin() as connection:
            result = connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET                 lease_until=clock_timestamp() + (:timeout * interval '1 second'),
                updated_at=clock_timestamp()
                WHERE message_id=:message_id
                  AND state='processing'
                  AND lease_token=:lease_token
                  AND lease_until > clock_timestamp()
            """), {
                "timeout": timeout,
                "message_id": message_id,
                "lease_token": lease_token,
            })
            return result.rowcount == 1

    def heartbeat(self, worker_id: str) -> None:
        with self.engine.begin() as connection:
            connection.execute(text("""
                UPDATE public.ingestion_outbox
                SET updated_at=now()
                WHERE lease_owner=:worker_id
                  AND state='processing'
            """), {"worker_id": worker_id})

    def metrics(self) -> dict[str, int]:
        with self.engine.connect() as connection:
            rows = connection.execute(text("""
                SELECT state, count(*) FROM public.ingestion_outbox GROUP BY state
            """)).all()
            backlog = connection.execute(text("""
                SELECT count(*) FROM public.ingestion_outbox
                WHERE state='ready' AND available_at <= clock_timestamp()
            """)).scalar_one()
            oldest_seconds = connection.execute(text("""
                SELECT COALESCE(extract(epoch FROM clock_timestamp()-min(created_at)),0)
                FROM public.ingestion_outbox
                WHERE state IN ('ready','processing')
            """)).scalar_one()
        result = {state: int(count) for state, count in rows}
        result["ready_backlog"] = int(backlog)
        result["oldest_backlog_seconds"] = int(oldest_seconds)
        return result
