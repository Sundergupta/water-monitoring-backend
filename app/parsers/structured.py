import json
from datetime import datetime
from decimal import Decimal, InvalidOperation
from defusedxml import ElementTree as ET


def parse_json(contents: str) -> list[dict]:
    payload = json.loads(contents)
    items = payload if isinstance(payload, list) else payload.get("readings") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        raise ValueError("JSON must contain a list or a readings array")
    return _validate_structured(items)


def parse_xml(contents: str) -> list[dict]:
    root = ET.fromstring(contents)
    items = []
    for node in root.findall(".//reading"):
        items.append({child.tag: child.text for child in node})
    if not items:
        raise ValueError("XML must contain reading elements")
    return _validate_structured(items)


def _validate_structured(items: list[dict]) -> list[dict]:
    parsed_rows = []
    for index, raw in enumerate(items, start=1):
        required = {"device_id", "timestamp", "flow_rate", "total_volume", "status"}
        if not required.issubset(raw):
            raise ValueError(f"Missing reading fields at item {index}")
        timestamp = datetime.fromisoformat(str(raw["timestamp"]).strip().replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            raise ValueError(f"Timestamp must include a timezone at item {index}")
        for field in ("flow_rate", "total_volume"):
            try:
                Decimal(str(raw[field]).strip())
            except (InvalidOperation, AttributeError) as error:
                raise ValueError(f"Invalid {field} at item {index}") from error
        parsed_rows.append({
            "device_id": str(raw["device_id"]).strip(),
            "timestamp": timestamp.isoformat(),
            "flow_rate": str(raw["flow_rate"]).strip(),
            "total_volume": str(raw["total_volume"]).strip(),
            "status": str(raw["status"]).strip(),
            "flow_unit": raw.get("flow_unit") or None,
            "volume_unit": raw.get("volume_unit") or None,
        })
    return parsed_rows
