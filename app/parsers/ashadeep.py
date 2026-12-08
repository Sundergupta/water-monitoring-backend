import csv
from datetime import datetime
from decimal import Decimal, InvalidOperation
from io import StringIO
from zoneinfo import ZoneInfo


DEVICE_BY_FILENAME = {
    "bw 1": "ASHADEEP_BW_1",
    "bw 2": "ASHADEEP_BW_2",
    "bw 3": "ASHADEEP_BW_3",
}


def parse_ashadeep_csv(
    text: str,
    filename: str,
    timezone_name: str = "Asia/Kolkata",
    device_mappings: dict[str, str] | None = None,
) -> list[dict]:
    lower = filename.lower()
    device_label = next((key.upper() for key in DEVICE_BY_FILENAME if key in lower), None)
    if not device_label:
        raise ValueError("Ashadeep device mapping could not be verified")
    device_id = (device_mappings or {}).get(device_label)

    reader = csv.DictReader(StringIO(text))
    required = {"IMEI No.", "Date", "Time", "Flow", "Total"}
    if not required.issubset(reader.fieldnames or []):
        raise ValueError("Unrecognized Ashadeep CSV headers")

    rows = []
    for index, raw in enumerate(reader, start=2):
        if not raw or all(not str(value).strip() for value in raw.values()):
            continue
        date_value = (raw.get("Date") or "").strip()
        time_value = (raw.get("Time") or "").strip()
        if not date_value or not time_value:
            raise ValueError(f"Missing timestamp at row {index}")
        parsed = None
        if "/" in time_value and " " in time_value:
            for time_format in ("%m/%d/%Y %H:%M", "%m/%d/%Y %H:%M:%S"):
                try:
                    parsed = datetime.strptime(time_value, time_format)
                    break
                except ValueError:
                    continue
        else:
            for date_format in ("%m/%d/%Y", "%Y-%m-%d", "%d/%m/%Y"):
                for time_format in ("%H:%M:%S", "%H:%M"):
                    try:
                        parsed = datetime.strptime(f"{date_value} {time_value}", f"{date_format} {time_format}")
                        break
                    except ValueError:
                        continue
                if parsed is not None:
                    break
        if parsed is None:
            raise ValueError(f"Invalid timestamp at row {index}")
        parsed = parsed.replace(tzinfo=ZoneInfo(timezone_name))
        timestamp = parsed.astimezone(ZoneInfo("UTC")).isoformat()

        values = {}
        for source_field, target_field in (("Flow", "flow_rate"), ("Total", "total_volume")):
            value = (raw.get(source_field) or "").strip()
            if not value:
                values[target_field] = None
                continue
            try:
                values[target_field] = str(Decimal(value))
            except InvalidOperation as error:
                raise ValueError(f"Invalid {source_field} at row {index}") from error

        imei = (raw.get("IMEI No.") or "").strip() or None
        rows.append({
            "device_id": device_id,
            "device_label": device_label,
            "source_imei": imei,
            "timestamp": timestamp,
            "flow_rate": values["flow_rate"],
            "total_volume": values["total_volume"],
            "status": None,
            "flow_unit": None,
            "volume_unit": None,
            "source_row_number": index,
            "source_values": {key: value for key, value in raw.items()},
            "uncertainty": "Units and status are not verified; Ashadeep timestamps are interpreted in configured timezone.",
        })
    if not rows:
        raise ValueError("No data rows")
    return rows
