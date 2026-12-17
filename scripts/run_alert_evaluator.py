from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import signal
import socket
import time
import uuid

from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.config import get_settings
from app.database import create_database_engine
from app.workers.alert_evaluator import (
    _record_worker_heartbeat,
    evaluate_alert_rules,
    stop_alert_evaluator,
)


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in ("worker_id", "evaluated", "error_type", "error_code"):
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        return json.dumps(payload, separators=(",", ":"))


def validate_alert_worker_role(engine: Engine) -> None:
    with engine.connect() as connection:
        status = connection.execute(text("""
            SELECT role.rolsuper OR role.rolcreatedb OR role.rolcreaterole
                       OR role.rolreplication OR role.rolbypassrls AS elevated,
                   has_database_privilege(current_user, current_database(), 'CONNECT') AS can_connect,
                   has_schema_privilege(current_user, 'public', 'USAGE') AS schema_usage,
                   has_any_column_privilege('public.devices', 'INSERT')
                       OR has_table_privilege('public.devices', 'INSERT')
                       OR has_any_column_privilege('public.devices', 'UPDATE')
                       OR has_table_privilege('public.devices', 'UPDATE')
                       OR has_table_privilege('public.devices', 'DELETE')
                       OR has_table_privilege('public.devices', 'TRUNCATE') AS device_write,
                   has_any_column_privilege('public.readings', 'INSERT')
                       OR has_table_privilege('public.readings', 'INSERT')
                       OR has_any_column_privilege('public.readings', 'UPDATE')
                       OR has_table_privilege('public.readings', 'UPDATE')
                       OR has_table_privilege('public.readings', 'DELETE')
                       OR has_table_privilege('public.readings', 'TRUNCATE') AS reading_write,
                   has_table_privilege('public.alert_rules', 'UPDATE')
                       OR has_table_privilege('public.alert_rules', 'DELETE')
                       OR has_table_privilege('public.alert_rules', 'TRUNCATE') AS rules_write,
                   has_table_privilege('public.alerts', 'DELETE')
                       OR has_table_privilege('public.alerts', 'TRUNCATE') AS alert_delete,
                   has_table_privilege('public.ingestion_outbox', 'SELECT')
                       OR has_table_privilege('public.ingestion_outbox', 'INSERT')
                       OR has_table_privilege('public.ingestion_outbox', 'UPDATE')
                       OR has_table_privilege('public.ingestion_outbox', 'DELETE') AS queue_access
            FROM pg_roles role
            WHERE role.rolname=current_user
        """)).mappings().one_or_none()
        if status is None:
            raise RuntimeError("Unable to validate alert evaluator database role")
        if (
            status["elevated"] or not status["can_connect"]
            or not status["schema_usage"] or status["device_write"]
            or status["reading_write"] or status["rules_write"]
            or status["alert_delete"] or status["queue_access"]
        ):
            raise RuntimeError("Alert evaluator database role is not least-privilege")


def run(interval_seconds: float) -> None:
    if interval_seconds < 1 or interval_seconds > 300:
        raise ValueError("Alert evaluation interval must be between 1 and 300 seconds")
    settings = get_settings()
    if not settings.alert_database_url:
        raise RuntimeError("ALERT_DATABASE_URL is not configured")
    engine = create_database_engine(
        settings.alert_database_url,
        principal="alert_evaluator",
    )
    worker_id = f"alert-evaluator-{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    stopping = False
    logger = logging.getLogger("water_monitoring.alert_evaluator")

    def request_stop(_signal, _frame) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    try:
        validate_alert_worker_role(engine)
        _record_worker_heartbeat(engine, worker_id, "running")
        logger.info("alert evaluator started", extra={"worker_id": worker_id})
        while not stopping:
            try:
                evaluated = evaluate_alert_rules(engine, worker_id)
                logger.info(
                    "alert evaluation completed",
                    extra={"worker_id": worker_id, "evaluated": evaluated},
                )
            except Exception as error:
                error_code = getattr(error, "code", None)
                try:
                    _record_worker_heartbeat(
                        engine,
                        worker_id,
                        "running",
                        error_code=error_code or type(error).__name__,
                    )
                except Exception as heartbeat_error:
                    logger.error(
                        "alert evaluator heartbeat update failed",
                        extra={
                            "worker_id": worker_id,
                            "error_type": type(heartbeat_error).__name__,
                            "error_code": getattr(heartbeat_error, "code", None),
                        },
                    )
                logger.error(
                    "alert evaluation cycle failed",
                    extra={
                        "worker_id": worker_id,
                        "error_type": type(error).__name__,
                        "error_code": error_code,
                    },
                )
            end = time.monotonic() + interval_seconds
            while not stopping and time.monotonic() < end:
                time.sleep(min(0.25, max(0.0, end - time.monotonic())))
    finally:
        try:
            stop_alert_evaluator(engine, worker_id)
        except Exception as error:
            logger.error(
                "alert evaluator stop heartbeat failed",
                extra={
                    "worker_id": worker_id,
                    "error_type": type(error).__name__,
                    "error_code": getattr(error, "code", None),
                },
            )
        engine.dispose()
        logger.info("alert evaluator stopped", extra={"worker_id": worker_id})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval-seconds", type=float, default=5)
    args = parser.parse_args()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    run(args.interval_seconds)


if __name__ == "__main__":
    main()
