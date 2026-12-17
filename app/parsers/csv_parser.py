import csv
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from io import StringIO
from pathlib import Path
from typing import Iterable, Sequence

from app.config import SensorParameterMapping


TEST_REQUIRED = {"device_id", "timestamp", "flow_rate", "total_volume", "status"}
TEST_OPTIONAL = {"flow_unit", "volume_unit"}
ALLOWED_STATUS = {"U", "C", "M", "F", "Z", "D"}
DEVICE_ID = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
NUMBER = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$")


def _validate_headers(
    headers: list[str],
    parameter_mappings: Sequence[SensorParameterMapping],
) -> None:
    if len(set(headers)) != len(headers):
        raise ValueError("CSV headers contain duplicate names")
    if not TEST_REQUIRED.issubset(headers):
        raise ValueError("CSV header must contain device_id,timestamp,flow_rate,total_volume,status")
    mapped_columns = {
        column
        for mapping in parameter_mappings
        for column in (mapping.column, mapping.unit_column)
        if column
    }
    unknown = set(headers) - TEST_REQUIRED - TEST_OPTIONAL - mapped_columns
    if unknown:
        raise ValueError(f"Unsupported CSV columns: {', '.join(sorted(unknown))}")
    missing = {
        column
        for mapping in parameter_mappings
        for column in (mapping.column, mapping.unit_column)
        if column and column not in headers
    }
    if missing:
        raise ValueError(f"Configured sensor columns are missing: {', '.join(sorted(missing))}")


def _parameter_values(
    raw: dict,
    parameter_mappings: Sequence[SensorParameterMapping],
) -> list[dict]:
    values = []
    for mapping in parameter_mappings:
        raw_value = raw.get(mapping.column)
        raw_value = raw_value.strip() if raw_value is not None else None
        unit = raw.get(mapping.unit_column) if mapping.unit_column else mapping.unit
        unit = unit.strip() if unit is not None else None
        values.append({
            "parameter_code": mapping.code,
            "raw_value": raw_value or None,
            "unit": unit or mapping.unit,
            "calibration_metadata": mapping.calibration_metadata,
        })
    return values


def _parse_rows(
    reader: csv.DictReader,
    parameter_mappings: Sequence[SensorParameterMapping],
) -> Iterable[dict]:
    _validate_headers(reader.fieldnames or [], parameter_mappings)
    parsed_rows = 0
    for index, raw in enumerate(reader, start=2):
        if not raw or all(value is None or not value.strip() for value in raw.values()):
            continue
        device_id = (raw.get("device_id") or "").strip()
        if not DEVICE_ID.fullmatch(device_id):
            raise ValueError(f"Invalid device_id at row {index}")
        timestamp = (raw.get("timestamp") or "").strip()
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError(f"Timestamp must include a timezone at row {index}")

        for field in ("flow_rate", "total_volume"):
            value = (raw.get(field) or "").strip()
            if not NUMBER.fullmatch(value):
                raise ValueError(f"Invalid {field} at row {index}")
            try:
                Decimal(value)
            except InvalidOperation as error:
                raise ValueError(f"Invalid {field} at row {index}") from error

        status = (raw.get("status") or "").strip()
        if status not in ALLOWED_STATUS:
            raise ValueError(f"Invalid status at row {index}")
        row = {
            "device_id": device_id,
            "timestamp": parsed.isoformat(),
            "flow_rate": raw["flow_rate"].strip(),
            "total_volume": raw["total_volume"].strip(),
            "status": status,
            "flow_unit": (raw.get("flow_unit") or "").strip() or None,
            "volume_unit": (raw.get("volume_unit") or "").strip() or None,
        }
        if parameter_mappings:
            row["parameter_values"] = _parameter_values(raw, parameter_mappings)
        parsed_rows += 1
        yield row
    if parsed_rows == 0:
        raise ValueError("No data rows")


def parse_test_csv(
    text: str,
    parameter_mappings: Sequence[SensorParameterMapping] = (),
) -> list[dict]:
    reader = csv.DictReader(StringIO(text))
    return list(_parse_rows(reader, parameter_mappings))


def parse_test_csv_file(
    path: Path,
    parameter_mappings: Sequence[SensorParameterMapping] = (),
) -> Iterable[dict]:
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        yield from _parse_rows(reader, parameter_mappings)
