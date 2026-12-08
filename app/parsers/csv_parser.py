import csv
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from io import StringIO
from pathlib import Path
from typing import Iterable


TEST_REQUIRED = {"device_id", "timestamp", "flow_rate", "total_volume", "status"}
TEST_OPTIONAL = {"flow_unit", "volume_unit"}
ALLOWED_STATUS = {"U", "C", "M", "F", "Z", "D"}
DEVICE_ID = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
NUMBER = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$")


def parse_test_csv(text: str) -> list[dict]:
    reader = csv.DictReader(StringIO(text))
    headers = reader.fieldnames or []
    if len(set(headers)) != len(headers):
        raise ValueError("CSV headers contain duplicate names")
    if not TEST_REQUIRED.issubset(headers):
        raise ValueError("CSV header must contain device_id,timestamp,flow_rate,total_volume,status")
    unknown = set(headers) - TEST_REQUIRED - TEST_OPTIONAL
    if unknown:
        raise ValueError(f"Unsupported CSV columns: {', '.join(sorted(unknown))}")

    rows = []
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
        rows.append({
            "device_id": device_id,
            "timestamp": parsed.isoformat(),
            "flow_rate": raw["flow_rate"].strip(),
            "total_volume": raw["total_volume"].strip(),
            "status": status,
            "flow_unit": (raw.get("flow_unit") or "").strip() or None,
            "volume_unit": (raw.get("volume_unit") or "").strip() or None,
        })
    if not rows:
        raise ValueError("No data rows")
    return rows
