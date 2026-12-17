from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.engine import Engine


ORGANIZATION_KEY = "__organization__"
MAX_EVALUATIONS_PER_CYCLE = 500
GLOBAL_EVENT_TYPES = {
    "database_failure",
    "ingestion_failure",
    "queue_backlog",
    "worker_failure",
}


def _record_worker_heartbeat(
    engine: Engine,
    worker_id: str,
    state: str,
    *,
    error_code: str | None = None,
) -> None:
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO public.alert_evaluator_heartbeats
                (worker_id, state, started_at, last_seen_at, evaluated_at, last_error)
            VALUES (
                :worker_id, :state, clock_timestamp(), clock_timestamp(),
                CASE WHEN :state='running' THEN clock_timestamp() ELSE NULL END,
                :error_code
            )
            ON CONFLICT (worker_id) DO UPDATE SET
                state=EXCLUDED.state,
                started_at=CASE
                    WHEN public.alert_evaluator_heartbeats.state='stopped'
                      OR public.alert_evaluator_heartbeats.last_seen_at
                         < clock_timestamp() - INTERVAL '2 minutes'
                    THEN clock_timestamp()
                    ELSE public.alert_evaluator_heartbeats.started_at
                END,
                last_seen_at=clock_timestamp(),
                stopped_at=CASE
                    WHEN EXCLUDED.state='stopped' THEN clock_timestamp()
                    ELSE NULL
                END,
                evaluated_at=CASE
                    WHEN EXCLUDED.state='running' THEN clock_timestamp()
                    ELSE public.alert_evaluator_heartbeats.evaluated_at
                END,
                last_error=EXCLUDED.last_error
        """), {
            "worker_id": worker_id,
            "state": state,
            "error_code": error_code,
        })


def _is_stale(
    connection,
    device_id: str,
    organization_id: str,
    stale_after_seconds: int,
) -> bool:
    recorded_at = connection.execute(text("""
        SELECT recorded_at
        FROM public.readings
        WHERE device_id=:device_id AND organization_id=:organization_id
        ORDER BY recorded_at DESC, id DESC
        LIMIT 1
    """), {
        "device_id": device_id,
        "organization_id": organization_id,
    }).scalar_one_or_none()
    if recorded_at is None:
        return True
    return bool(connection.execute(text("""
        SELECT clock_timestamp() - CAST(:recorded_at AS timestamptz)
               > CAST(:seconds AS integer) * INTERVAL '1 second'
    """), {
        "recorded_at": recorded_at,
        "seconds": stale_after_seconds,
    }).scalar_one())


def _evaluate_condition(
    connection,
    rule,
    device_id: str | None,
    organization_id: str,
    previously_active: bool,
) -> tuple[bool | None, str]:
    event_type = rule["event_type"]
    parameter_code = rule["parameter_code"]
    stale_after = int(
        rule["stale_after_seconds"] or rule["evaluation_interval_seconds"]
    )

    if event_type in {
        "device_offline", "stale_reading", "device_communication_failure",
    }:
        if device_id is None:
            return None, "Device-scoped rule has no device."
        active = _is_stale(
            connection,
            device_id,
            str(organization_id),
            stale_after,
        )
        return active, f"Device {device_id} has no recent reading."

    if event_type == "missing_reading":
        if device_id is None or not parameter_code:
            return None, "Missing-reading rule requires a device and parameter."
        latest = connection.execute(text("""
            SELECT r.recorded_at, pv.parameter_code, pv.raw_value,
                   pv.validated_numeric_value, pv.validated_text_value,
                   pv.quality_flag
            FROM public.readings r
            LEFT JOIN public.reading_parameter_values pv
              ON pv.reading_id=r.id AND pv.parameter_code=:parameter_code
            WHERE r.device_id=:device_id
              AND r.organization_id=:organization_id
            ORDER BY r.recorded_at DESC, r.id DESC
            LIMIT 1
        """), {
            "device_id": device_id,
            "organization_id": organization_id,
            "parameter_code": parameter_code,
        }).mappings().first()
        missing = (
            latest is None
            or latest["parameter_code"] is None
            or latest["quality_flag"] == "missing"
        )
        if latest is not None and not missing:
            age = connection.execute(text("""
                SELECT clock_timestamp() - CAST(:recorded_at AS timestamptz)
                       > CAST(:seconds AS integer) * INTERVAL '1 second'
            """), {
                "recorded_at": latest["recorded_at"],
                "seconds": stale_after,
            }).scalar_one()
            missing = bool(age)
        return missing, f"Parameter {parameter_code} is missing or stale on {device_id}."

    if event_type == "invalid_reading":
        if device_id is None:
            return None, "Invalid-reading rule requires a device."
        quality = connection.execute(text("""
            SELECT pv.quality_flag
            FROM public.readings r
            JOIN public.reading_parameter_values pv ON pv.reading_id=r.id
            WHERE r.device_id=:device_id
              AND r.organization_id=:organization_id
              AND (:parameter_code IS NULL OR pv.parameter_code=:parameter_code)
            ORDER BY r.recorded_at DESC, r.id DESC
            LIMIT 1
        """), {
            "device_id": device_id,
            "organization_id": organization_id,
            "parameter_code": parameter_code,
        }).scalar_one_or_none()
        return quality == "invalid", f"Invalid sensor reading detected on {device_id}."

    if event_type == "threshold_violation":
        if device_id is None or not parameter_code:
            return None, "Threshold rule requires a device and parameter."
        reading = connection.execute(text("""
            SELECT pv.validated_numeric_value, pv.quality_flag
            FROM public.reading_parameter_values pv
            JOIN public.readings r ON r.id=pv.reading_id
            WHERE r.device_id=:device_id
              AND r.organization_id=:organization_id
              AND pv.parameter_code=:parameter_code
            ORDER BY r.recorded_at DESC, r.id DESC
            LIMIT 1
        """), {
            "device_id": device_id,
            "organization_id": organization_id,
            "parameter_code": parameter_code,
        }).mappings().first()
        if (
            reading is None
            or reading["quality_flag"] != "valid"
            or reading["validated_numeric_value"] is None
            or rule["threshold"] is None
        ):
            return False, f"No valid threshold value is available for {parameter_code}."
        value = float(reading["validated_numeric_value"])
        threshold = float(rule["threshold"])
        hysteresis = float(rule["hysteresis"] or 0) if previously_active else 0
        comparison = rule["comparison"]
        if comparison == "gt":
            active = value > threshold - hysteresis
        elif comparison == "gte":
            active = value >= threshold - hysteresis
        elif comparison == "lt":
            active = value < threshold + hysteresis
        elif comparison == "lte":
            active = value <= threshold + hysteresis
        elif comparison == "eq":
            active = value == threshold
        else:
            return None, "Threshold rule has no valid comparison."
        return active, f"Parameter {parameter_code} on {device_id} violated a configured threshold."

    if event_type == "ingestion_failure":
        failures = connection.execute(text("""
            SELECT count(*)
            FROM public.raw_files
            WHERE organization_id=:organization_id
              AND processing_status IN ('failed', 'failed_too_large')
              AND received_at >= clock_timestamp() - INTERVAL '24 hours'
        """), {"organization_id": organization_id}).scalar_one()
        active = int(failures) > 0
        return active, f"{int(failures)} ingestion file failure(s) occurred in the last 24 hours."

    if event_type == "worker_failure":
        healthy = connection.execute(text("""
            SELECT EXISTS (
                SELECT 1
                FROM public.ingestion_worker_heartbeats
                WHERE state='running'
                  AND last_seen_at >= clock_timestamp() - INTERVAL '2 minutes'
            )
        """)).scalar_one()
        return not bool(healthy), "The ingestion worker has no recent heartbeat."

    if event_type in {"queue_backlog", "database_failure"}:
        return None, (
            "This system-level condition requires independent monitoring; "
            "queue records have no tenant owner and database failure prevents "
            "the evaluator from persisting its own alert."
        )

    return None, "Unsupported alert rule type."


def _record_alert(
    connection,
    rule,
    device_id: str | None,
    site_id: str | None,
    organization_id: str,
    condition_active: bool,
    description: str,
) -> None:
    dedupe_scope = device_id or ORGANIZATION_KEY
    dedupe_key = f"{organization_id}:{dedupe_scope}:{rule['id']}"
    existing = connection.execute(text("""
        SELECT id, state, resolved_at
        FROM public.alerts
        WHERE dedupe_key=:dedupe_key
        FOR UPDATE
    """), {"dedupe_key": dedupe_key}).mappings().first()

    if condition_active:
        if existing is None:
            alert_id = uuid.uuid4()
            connection.execute(text("""
                INSERT INTO public.alerts
                    (id, organization_id, site_id, device_id, rule_id,
                     event_type, dedupe_key, severity, state, description)
                VALUES (:id, :organization_id, :site_id, :device_id, :rule_id,
                        :event_type, :dedupe_key, :severity, 'open', :description)
            """), {
                "id": alert_id,
                "organization_id": organization_id,
                "site_id": site_id,
                "device_id": device_id,
                "rule_id": rule["id"],
                "event_type": rule["event_type"],
                "dedupe_key": dedupe_key,
                "severity": rule["severity"],
                "description": description,
            })
            connection.execute(text("""
                INSERT INTO public.alert_events
                    (alert_id, organization_id, site_id, action, details)
                VALUES (:alert_id, :organization_id, :site_id,
                        'created', jsonb_build_object('source', 'automatic_evaluator'))
            """), {
                "alert_id": alert_id,
                "organization_id": organization_id,
                "site_id": site_id,
            })
        elif existing["state"] == "resolved":
            cooldown = int(rule["cooldown_seconds"] or 0)
            can_reopen = (
                existing["resolved_at"] is None
                or connection.execute(text("""
                    SELECT CAST(:resolved_at AS timestamptz)
                           <= clock_timestamp()
                              - CAST(:cooldown AS integer) * INTERVAL '1 second'
                """), {
                    "resolved_at": existing["resolved_at"],
                    "cooldown": cooldown,
                }).scalar_one()
            )
            if can_reopen:
                connection.execute(text("""
                    UPDATE public.alerts
                    SET state='open', resolved_at=NULL, resolved_by=NULL,
                        last_seen_at=clock_timestamp(), description=:description
                    WHERE id=:id
                """), {"id": existing["id"], "description": description})
                connection.execute(text("""
                    INSERT INTO public.alert_events
                        (alert_id, organization_id, site_id, action, details)
                    VALUES (:alert_id, :organization_id, :site_id,
                            'reopened', jsonb_build_object('source', 'automatic_evaluator'))
                """), {
                    "alert_id": existing["id"],
                    "organization_id": organization_id,
                    "site_id": site_id,
                })
        else:
            connection.execute(text("""
                UPDATE public.alerts
                SET last_seen_at=clock_timestamp(), description=:description
                WHERE id=:id
            """), {"id": existing["id"], "description": description})
        return

    if existing is None or existing["state"] == "resolved":
        return
    connection.execute(text("""
        UPDATE public.alerts
        SET state='resolved',
            resolved_at=clock_timestamp(),
            resolved_by=NULL,
            last_seen_at=clock_timestamp()
        WHERE id=:id
    """), {"id": existing["id"]})
    connection.execute(text("""
        INSERT INTO public.alert_events
            (alert_id, organization_id, site_id, action, details)
        VALUES (:alert_id, :organization_id, :site_id, 'resolved',
                jsonb_build_object('source', 'automatic_evaluator'))
    """), {
        "alert_id": existing["id"],
        "organization_id": organization_id,
        "site_id": site_id,
    })


def _evaluate_organization(
    engine: Engine,
    worker_id: str,
    organization_id: str,
    max_evaluations: int,
) -> int:
    evaluated = 0
    with engine.begin() as connection:
        connection.execute(text("""
            SELECT set_config('app.user_role', 'industry_admin', true),
                   set_config('app.organization_id', :organization_id, true),
                   set_config('app.site_id', '', true)
        """), {"organization_id": organization_id})
        candidates = connection.execute(text("""
            SELECT ar.*,
                   d.device_id AS evaluated_device_id,
                   d.site_id AS evaluated_site_id,
                   COALESCE(d.device_id, :organization_key) AS evaluation_key,
                   state.last_evaluated_at,
                   state.condition_active AS previous_condition_active
            FROM public.alert_rules ar
            LEFT JOIN public.devices d
              ON d.organization_id=ar.organization_id
             AND (ar.site_id IS NULL OR d.site_id=ar.site_id)
             AND (ar.device_id IS NULL OR d.device_id=ar.device_id)
             AND (ar.event_type NOT IN
                    ('database_failure','ingestion_failure','queue_backlog','worker_failure')
                  OR ar.device_id IS NOT NULL)
            LEFT JOIN public.alert_rule_evaluation_state state
              ON state.rule_id=ar.id
             AND state.evaluation_key=COALESCE(d.device_id, :organization_key)
            WHERE ar.enabled=true
              AND ar.organization_id=CAST(:organization_id AS uuid)
              AND (
                    state.last_evaluated_at IS NULL
                    OR state.last_evaluated_at <= clock_timestamp()
                       - ar.evaluation_interval_seconds * INTERVAL '1 second'
              )
              AND (
                    d.device_id IS NOT NULL
                    OR ar.event_type IN
                       ('database_failure','ingestion_failure','queue_backlog','worker_failure')
              )
            ORDER BY state.last_evaluated_at NULLS FIRST, ar.id, d.device_id
            LIMIT :max_evaluations
        """), {
            "organization_id": organization_id,
            "organization_key": ORGANIZATION_KEY,
            "max_evaluations": max_evaluations,
        }).mappings().all()

        for rule in candidates:
            device_id = rule["evaluated_device_id"]
            evaluation_key = rule["evaluation_key"]
            site_id = rule["evaluated_site_id"] or rule["site_id"]
            connection.execute(text("""
                INSERT INTO public.alert_rule_evaluation_state
                    (rule_id, evaluation_key, organization_id, site_id, device_id)
                VALUES (:rule_id, :evaluation_key, :organization_id, :site_id, :device_id)
                ON CONFLICT (rule_id, evaluation_key) DO NOTHING
            """), {
                "rule_id": rule["id"],
                "evaluation_key": evaluation_key,
                "organization_id": organization_id,
                "site_id": site_id,
                "device_id": device_id,
            })
            state = connection.execute(text("""
                SELECT last_evaluated_at, condition_active
                FROM public.alert_rule_evaluation_state
                WHERE rule_id=:rule_id AND evaluation_key=:evaluation_key
                FOR UPDATE SKIP LOCKED
            """), {
                "rule_id": rule["id"],
                "evaluation_key": evaluation_key,
            }).mappings().first()
            if state is None:
                continue
            if state["last_evaluated_at"] is not None:
                is_due = connection.execute(text("""
                    SELECT CAST(:last_evaluated_at AS timestamptz)
                           <= clock_timestamp()
                              - CAST(:interval_seconds AS integer) * INTERVAL '1 second'
                """), {
                    "last_evaluated_at": state["last_evaluated_at"],
                    "interval_seconds": rule["evaluation_interval_seconds"],
                }).scalar_one()
                if not is_due:
                    continue

            active, description = _evaluate_condition(
                connection,
                rule,
                device_id,
                organization_id,
                bool(state["condition_active"]),
            )
            if active is None:
                connection.execute(text("""
                    UPDATE public.alert_rule_evaluation_state
                    SET last_evaluated_at=clock_timestamp(),
                        updated_at=clock_timestamp()
                    WHERE rule_id=:rule_id AND evaluation_key=:evaluation_key
                """), {
                    "rule_id": rule["id"],
                    "evaluation_key": evaluation_key,
                })
                continue
            _record_alert(
                connection,
                rule,
                device_id,
                site_id,
                organization_id,
                active,
                description,
            )
            connection.execute(text("""
                UPDATE public.alert_rule_evaluation_state
                SET last_evaluated_at=clock_timestamp(),
                    condition_active=:active,
                    updated_at=clock_timestamp()
                WHERE rule_id=:rule_id AND evaluation_key=:evaluation_key
            """), {
                "rule_id": rule["id"],
                "evaluation_key": evaluation_key,
                "active": active,
            })
            evaluated += 1
    return evaluated


def evaluate_alert_rules(
    engine: Engine,
    worker_id: str,
    *,
    now_seconds: int | None = None,
) -> int:
    del now_seconds
    if not worker_id or len(worker_id) > 128:
        raise ValueError("Invalid alert worker ID")
    _record_worker_heartbeat(engine, worker_id, "running")

    with engine.connect() as connection:
        organizations = connection.execute(text("""
            SELECT id FROM public.organizations
            WHERE active=true
            ORDER BY id
        """)).scalars().all()

    evaluated = 0
    for organization_id in organizations:
        remaining = MAX_EVALUATIONS_PER_CYCLE - evaluated
        if remaining <= 0:
            break
        evaluated += _evaluate_organization(
            engine,
            worker_id,
            str(organization_id),
            remaining,
        )
    return evaluated


def stop_alert_evaluator(engine: Engine, worker_id: str) -> None:
    _record_worker_heartbeat(engine, worker_id, "stopped")
