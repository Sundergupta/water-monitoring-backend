from decimal import Decimal, InvalidOperation
from datetime import datetime
from pathlib import Path

from openpyxl import load_workbook


def parse_xlsx(path: Path) -> list[dict]:
    workbook = load_workbook(path, read_only=True, data_only=True)
    sheet = workbook.active
    rows = sheet.iter_rows(values_only=True)
    try:
        headers = [str(value).strip() if value is not None else "" for value in next(rows)]
    except StopIteration as error:
        raise ValueError("No data rows") from error
    if len(set(headers)) != len(headers):
        raise ValueError("Spreadsheet headers contain duplicate names")
    required = {"device_id", "timestamp", "flow_rate", "total_volume", "status"}
    if not required.issubset(headers):
        raise ValueError("XLSX must contain device_id,timestamp,flow_rate,total_volume,status")

    parsed_rows = []
    for index, values in enumerate(rows, start=2):
        raw = dict(zip(headers, values))
        if not any(value not in (None, "") for value in raw.values()):
            continue
        timestamp = raw["timestamp"]
        if isinstance(timestamp, datetime):
            parsed_timestamp = timestamp
        else:
            parsed_timestamp = datetime.fromisoformat(str(timestamp).strip().replace("Z", "+00:00"))
        if parsed_timestamp.tzinfo is None:
            raise ValueError(f"Timestamp must include a timezone at row {index}")
        for field in ("flow_rate", "total_volume"):
            value = raw[field]
            if value is None:
                raise ValueError(f"Missing {field} at row {index}")
            try:
                Decimal(str(value).strip())
            except InvalidOperation as error:
                raise ValueError(f"Invalid {field} at row {index}") from error
        parsed_rows.append({
            "device_id": str(raw["device_id"]).strip(),
            "timestamp": parsed_timestamp.isoformat(),
            "flow_rate": str(raw["flow_rate"]).strip(),
            "total_volume": str(raw["total_volume"]).strip(),
            "status": str(raw["status"]).strip(),
            "flow_unit": str(raw["flow_unit"]).strip() if raw.get("flow_unit") not in (None, "") else None,
            "volume_unit": str(raw["volume_unit"]).strip() if raw.get("volume_unit") not in (None, "") else None,
        })
    workbook.close()
    if not parsed_rows:
        raise ValueError("No data rows")
    return parsed_rows
