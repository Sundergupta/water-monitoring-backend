from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
from sqlalchemy import text
from sqlalchemy.engine import Engine
from typing import Iterable

from app.ingestion.checkpoint import (
    assert_queue_lease,
    persist_checkpoint,
    reset_checkpoint,
)


def insert_readings_batch(
    engine: Engine,
    rows: list[dict],
    source_type: str,
    batch_size: int = 1000,
) -> int:
    if batch_size not in {100, 500, 1000, 5000, 10000}:
        raise ValueError("Unsupported batch size")
    inserted = 0
    with engine.begin() as connection:
        for start in range(0, len(rows), batch_size):
            batch = rows[start:start + batch_size]
            for reading in batch:
                connection.execute(text("""
                    INSERT INTO public.devices (device_id, device_name)
                    VALUES (:device_id, :device_name)
                    ON CONFLICT (device_id) DO NOTHING
                """), {
                    "device_id": reading["device_id"],
                    "device_name": reading["device_id"].replace("_", " "),
                })
            result = connection.execute(text("""
                INSERT INTO public.readings
                    (device_id, recorded_at, flow_rate, total_volume, flow_unit,
                     volume_unit, status, source_type)
                VALUES
                    (:device_id, CAST(:recorded_at AS timestamptz), :flow_rate,
                     :total_volume, :flow_unit, :volume_unit, :status,
                     :source_type)
                ON CONFLICT (device_id, recorded_at, source_type) DO NOTHING
            """), [
                {
                    "device_id": row["device_id"],
                    "recorded_at": row["timestamp"],
                    "flow_rate": row["flow_rate"],
                    "total_volume": row["total_volume"],
                    "flow_unit": row["flow_unit"],
                    "volume_unit": row["volume_unit"],
                    "status": row["status"],
                    "source_type": source_type,
                }
                for row in batch
            ])
            inserted += result.rowcount
    return inserted


def copy_readings_staging(
    engine: Engine,
    rows: Iterable[dict],
    source_type: str,
    raw_file_id: int | None = None,
    chunk_size: int = 5000,
    file_hash: str | None = None,
    renew_callback: Callable[[], bool] | None = None,
    environment_id: str = "default",
    parser_version: str = "1",
    failure_injector: Callable[[str], None] | None = None,
    lease: tuple[str, str] | None = None,
) -> int:
    if chunk_size not in {5000, 10000, 25000, 50000}:
        raise ValueError("Unsupported COPY chunk size")
    inserted = 0
    chunk = []
    row_number = 0
    if raw_file_id is not None and file_hash is not None:
        with engine.begin() as connection:
            reset_checkpoint(
                connection,
                environment_id,
                source_type,
                raw_file_id,
                file_hash,
                parser_version,
                lease,
            )
    for row_number, row in enumerate(rows, start=1):
        chunk.append(row)
        if len(chunk) >= chunk_size:
            inserted += _copy_chunk(
                engine, chunk, source_type, raw_file_id, file_hash,
                environment_id, parser_version, row_number, failure_injector,
                lease,
            )
            chunk.clear()
            if renew_callback:
                renewed = renew_callback()
                if renewed is False:
                    raise RuntimeError("Ingestion queue lease was lost")
    if chunk:
        inserted += _copy_chunk(
            engine, chunk, source_type, raw_file_id, file_hash,
            environment_id, parser_version, row_number, failure_injector,
            lease,
        )
        if renew_callback:
            renewed = renew_callback()
            if renewed is False:
                raise RuntimeError("Ingestion queue lease was lost")
    return inserted


def _copy_chunk(
    engine: Engine,
    rows: list[dict],
    source_type: str,
    raw_file_id: int | None,
    file_hash: str | None,
    environment_id: str,
    parser_version: str,
    last_committed_row: int,
    failure_injector: Callable[[str], None] | None,
    lease: tuple[str, str] | None,
) -> int:
    with engine.begin() as active_connection:
        if lease is not None:
            assert_queue_lease(active_connection, *lease)
        active_connection.execute(text("""
            CREATE TEMP TABLE staging_readings (
                device_id text,
                recorded_at timestamptz,
                flow_rate numeric,
                total_volume numeric,
                flow_unit text,
                volume_unit text,
                status text,
                source_type text,
                raw_file_id bigint
            ) ON COMMIT DROP
        """))
        raw_connection = active_connection.connection
        cursor = raw_connection.cursor()
        with cursor.copy(
            "COPY staging_readings "
            "(device_id,recorded_at,flow_rate,total_volume,flow_unit,"
            "volume_unit,status,source_type,raw_file_id) FROM STDIN"
        ) as copy:
            for index, row in enumerate(rows):
                copy.write_row((
                    row["device_id"], row["timestamp"], row["flow_rate"],
                    row["total_volume"], row["flow_unit"], row["volume_unit"],
                    row["status"], source_type, raw_file_id,
                ))
                if index == 0 and failure_injector:
                    failure_injector("during_copy")
        active_connection.execute(text("""
            INSERT INTO public.devices (device_id, device_name)
            SELECT DISTINCT device_id, replace(device_id, '_', ' ')
            FROM staging_readings
            ON CONFLICT (device_id) DO NOTHING
        """))
        result = active_connection.execute(text("""
            INSERT INTO public.readings
                (device_id, recorded_at, flow_rate, total_volume, flow_unit,
                 volume_unit, status, source_type, raw_file_id)
            SELECT device_id, recorded_at, flow_rate, total_volume, flow_unit,
                   volume_unit, status, source_type, raw_file_id
            FROM staging_readings
            ON CONFLICT (device_id, recorded_at, source_type) DO NOTHING
        """))
        inserted = result.rowcount
        mismatches = active_connection.execute(text("""
            SELECT count(*)
            FROM staging_readings AS staged
            LEFT JOIN public.readings AS persisted
              ON persisted.device_id = staged.device_id
             AND persisted.recorded_at = staged.recorded_at
             AND persisted.source_type = staged.source_type
            WHERE persisted.id IS NULL
               OR persisted.flow_rate IS DISTINCT FROM staged.flow_rate
               OR persisted.total_volume IS DISTINCT FROM staged.total_volume
               OR persisted.flow_unit IS DISTINCT FROM staged.flow_unit
               OR persisted.volume_unit IS DISTINCT FROM staged.volume_unit
               OR persisted.status IS DISTINCT FROM staged.status
        """)).scalar_one()
        if mismatches:
            raise RuntimeError(
                f"Detected {mismatches} existing reading(s) with conflicting values"
            )
        parameter_rows = _prepare_parameter_values(active_connection, rows)
        if parameter_rows:
            active_connection.execute(text("""
                CREATE TEMP TABLE staging_sensor_values (
                    device_id text NOT NULL,
                    recorded_at timestamptz NOT NULL,
                    source_type text NOT NULL,
                    parameter_code text NOT NULL,
                    raw_value text,
                    validated_numeric_value numeric,
                    validated_text_value text,
                    unit text,
                    quality_flag text NOT NULL,
                    calibration_metadata jsonb NOT NULL
                ) ON COMMIT DROP
            """))
            with cursor.copy(
                "COPY staging_sensor_values "
                "(device_id,recorded_at,source_type,parameter_code,raw_value,"
                "validated_numeric_value,validated_text_value,unit,quality_flag,"
                "calibration_metadata) FROM STDIN"
            ) as copy:
                for parameter in parameter_rows:
                    copy.write_row((
                        parameter["device_id"],
                        parameter["recorded_at"],
                        source_type,
                        parameter["parameter_code"],
                        parameter["raw_value"],
                        parameter["validated_numeric_value"],
                        parameter["validated_text_value"],
                        parameter["unit"],
                        parameter["quality_flag"],
                        parameter["calibration_metadata"],
                    ))
            active_connection.execute(text("""
                INSERT INTO public.reading_parameter_values
                    (reading_id, parameter_code, raw_value,
                     validated_numeric_value, validated_text_value, unit,
                     quality_flag, calibration_metadata, validated_at)
                SELECT reading.id, staged.parameter_code, staged.raw_value,
                       staged.validated_numeric_value, staged.validated_text_value,
                       staged.unit, staged.quality_flag,
                       staged.calibration_metadata, clock_timestamp()
                FROM (
                    SELECT DISTINCT ON (
                        device_id, recorded_at, source_type, parameter_code
                    ) *
                    FROM staging_sensor_values
                    ORDER BY device_id, recorded_at, source_type, parameter_code
                ) AS staged
                JOIN public.readings AS reading
                  ON reading.device_id=staged.device_id
                 AND reading.recorded_at=staged.recorded_at
                 AND reading.source_type=staged.source_type
                ON CONFLICT (reading_id, parameter_code) DO NOTHING
            """))
            parameter_mismatches = active_connection.execute(text("""
                SELECT count(*)
                FROM staging_sensor_values AS staged
                JOIN public.readings AS reading
                  ON reading.device_id=staged.device_id
                 AND reading.recorded_at=staged.recorded_at
                 AND reading.source_type=staged.source_type
                JOIN public.reading_parameter_values AS persisted
                  ON persisted.reading_id=reading.id
                 AND persisted.parameter_code=staged.parameter_code
                WHERE persisted.raw_value IS DISTINCT FROM staged.raw_value
                   OR persisted.validated_numeric_value
                        IS DISTINCT FROM staged.validated_numeric_value
                   OR persisted.validated_text_value
                        IS DISTINCT FROM staged.validated_text_value
                   OR persisted.unit IS DISTINCT FROM staged.unit
                   OR persisted.quality_flag IS DISTINCT FROM staged.quality_flag
                   OR persisted.calibration_metadata
                        IS DISTINCT FROM staged.calibration_metadata
            """)).scalar_one()
            if parameter_mismatches:
                raise RuntimeError(
                    "Detected conflicting values for "
                    f"{parameter_mismatches} existing sensor parameter(s)"
                )
        if raw_file_id is not None and file_hash is not None:
            persist_checkpoint(
                active_connection,
                environment_id,
                source_type,
                raw_file_id,
                file_hash,
                parser_version,
                last_committed_row,
                lease,
            )
    if failure_injector:
        failure_injector("after_chunk_commit")
    return inserted


def _prepare_parameter_values(connection, rows: list[dict]) -> list[dict]:
    configured = [
        (row, value)
        for row in rows
        for value in row.get("parameter_values", ())
    ]
    if not configured:
        return []

    codes = sorted({str(value.get("parameter_code", "")) for _, value in configured})
    catalog_rows = connection.execute(text("""
        SELECT code, value_kind, default_unit, validation_min, validation_max, active
        FROM public.monitoring_parameters
        WHERE code = ANY(:codes)
    """), {"codes": codes}).mappings().all()
    catalog = {row["code"]: row for row in catalog_rows}
    missing = [code for code in codes if code not in catalog or not catalog[code]["active"]]
    if missing:
        raise ValueError(
            "Sensor parameter catalog entries are missing or inactive: "
            + ", ".join(missing)
        )

    prepared: dict[tuple[str, datetime, str], tuple[tuple, dict]] = {}
    for reading, value in configured:
        code = str(value.get("parameter_code", ""))
        raw_value = value.get("raw_value")
        raw_value = str(raw_value).strip() if raw_value is not None else None
        raw_value = raw_value or None
        metadata = value.get("calibration_metadata", {})
        if not isinstance(metadata, dict):
            raise ValueError("Sensor calibration metadata must be a JSON object")
        metadata_json = json.dumps(
            metadata,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        unit = value.get("unit") or catalog[code]["default_unit"]
        if unit is not None:
            unit = str(unit).strip() or None
            if unit is not None and len(unit) > 64:
                raise ValueError("Sensor unit exceeds 64 characters")

        validated_numeric = None
        validated_text = None
        if raw_value is None:
            quality_flag = "missing"
        elif catalog[code]["value_kind"] == "numeric":
            try:
                numeric_value = Decimal(raw_value)
            except InvalidOperation:
                numeric_value = None
            if numeric_value is None or not numeric_value.is_finite():
                quality_flag = "invalid"
            elif (
                catalog[code]["validation_min"] is not None
                and numeric_value < catalog[code]["validation_min"]
            ) or (
                catalog[code]["validation_max"] is not None
                and numeric_value > catalog[code]["validation_max"]
            ):
                quality_flag = "invalid"
            else:
                quality_flag = "valid"
                validated_numeric = numeric_value
        elif catalog[code]["value_kind"] in {"text", "status"}:
            quality_flag = "valid"
            validated_text = raw_value
        else:
            raise ValueError(f"Unsupported sensor parameter type for {code}")

        timestamp = datetime.fromisoformat(
            str(reading["timestamp"]).replace("Z", "+00:00")
        )
        if timestamp.tzinfo is None:
            raise ValueError("Sensor reading timestamp must include a timezone")
        timestamp = timestamp.astimezone(timezone.utc)
        key = (reading["device_id"], timestamp, code)
        parameter = {
            "device_id": reading["device_id"],
            "recorded_at": timestamp,
            "parameter_code": code,
            "raw_value": raw_value,
            "validated_numeric_value": validated_numeric,
            "validated_text_value": validated_text,
            "unit": unit,
            "quality_flag": quality_flag,
            "calibration_metadata": metadata_json,
        }
        signature = tuple(parameter[name] for name in (
            "raw_value", "validated_numeric_value", "validated_text_value",
            "unit", "quality_flag", "calibration_metadata",
        ))
        previous = prepared.get(key)
        if previous is not None and previous[0] != signature:
            raise RuntimeError(
                "Conflicting sensor parameter values for duplicate reading "
                f"{reading['device_id']} / {code}"
            )
        prepared[key] = (signature, parameter)
    return [entry[1] for entry in prepared.values()]
