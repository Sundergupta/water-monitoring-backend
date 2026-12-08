from pathlib import Path


MEASUREMENT_EXTENSIONS = {".csv", ".xlsx", ".xls", ".json", ".xml", ".txt", ".log", ".dat"}
REGISTER_ONLY_EXTENSIONS = {".pdf", ".jpg", ".jpeg", ".png", ".zip"}
SUPPORTED_CSV_NAMES = ("test_", "flowmeter data format ashadeep society")


def detect_format(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix in MEASUREMENT_EXTENSIONS:
        if suffix == ".csv":
            lower = path.name.lower()
            if lower.startswith("test_"):
                return "test_csv"
            if lower.startswith("flowmeter data format ashadeep society"):
                return "ashadeep_csv"
            return "csv"
        return suffix.lstrip(".")
    if suffix in REGISTER_ONLY_EXTENSIONS:
        return "unsupported_registered"
    return "unsupported_registered"
