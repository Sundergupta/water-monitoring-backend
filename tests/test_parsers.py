from app.parsers.csv_parser import parse_test_csv
from app.parsers.csv_parser import parse_test_csv_file
from app.parsers.ashadeep import parse_ashadeep_csv
from app.config import SensorParameterMapping
from app.parsers.spreadsheet import parse_xlsx
from pathlib import Path
from openpyxl import Workbook
import tempfile


def test_preserves_test_csv_values():
    text = "device_id,timestamp,flow_rate,total_volume,status\nTEST_01,2026-12-01T10:00:00+05:30,12.50,100.25,U\n"
    rows = parse_test_csv(text)
    assert rows[0]["device_id"] == "TEST_01"
    assert rows[0]["flow_rate"] == "12.50"
    assert rows[0]["total_volume"] == "100.25"


def test_configured_sensor_columns_are_preserved_with_unit_and_calibration():
    mappings = [
        SensorParameterMapping(
            code="ph",
            column="pH",
            unit_column="pH_unit",
            calibration_metadata={"calibration_id": "synthetic-only"},
        ),
        SensorParameterMapping(code="bod", column="BOD", unit="mg/L"),
    ]
    text = (
        "device_id,timestamp,flow_rate,total_volume,status,pH,pH_unit,BOD\n"
        "TEST_01,2026-12-01T10:00:00+05:30,12.50,100.25,U,7.20,pH-units,\n"
    )
    row = parse_test_csv(text, mappings)[0]
    assert row["parameter_values"] == [
        {
            "parameter_code": "ph",
            "raw_value": "7.20",
            "unit": "pH-units",
            "calibration_metadata": {"calibration_id": "synthetic-only"},
        },
        {
            "parameter_code": "bod",
            "raw_value": None,
            "unit": "mg/L",
            "calibration_metadata": {},
        },
    ]


def test_configured_sensor_mapping_requires_its_csv_columns():
    mappings = [SensorParameterMapping(code="ph", column="pH")]
    text = "device_id,timestamp,flow_rate,total_volume,status\n"
    try:
        parse_test_csv(text, mappings)
        assert False, "Expected ValueError"
    except ValueError as error:
        assert "Configured sensor columns are missing" in str(error)


def test_streaming_parser_rejects_header_only_file():
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "empty.csv"
        path.write_text(
            "device_id,timestamp,flow_rate,total_volume,status\n",
            encoding="utf-8",
        )
        try:
            list(parse_test_csv_file(path))
            assert False, "Expected ValueError"
        except ValueError as error:
            assert str(error) == "No data rows"


def test_rejects_missing_timezone():
    text = "device_id,timestamp,flow_rate,total_volume,status\nTEST_01,2026-12-01T10:00:00,12,100,U\n"
    try:
        parse_test_csv(text)
        assert False, "Expected ValueError"
    except ValueError:
        pass


def test_ashadeep_filename_mapping():
    text = "IMEI No.,Date,Time,Flow,Total\n860000000000001,2026-12-01,10:00:00,1.25,200.50\n"
    rows = parse_ashadeep_csv(text, "Flowmeter Data format Ashadeep society-BW 1.csv")
    assert rows[0]["device_id"] is None
    assert rows[0]["device_label"] == "BW 1"
    assert rows[0]["flow_rate"] == "1.25"
    assert rows[0]["total_volume"] == "200.50"
    assert rows[0]["source_row_number"] == 2
    assert rows[0]["source_values"]["IMEI No."] == "860000000000001"


def test_ashadeep_preserves_missing_values_and_uses_configured_timezone():
    text = "IMEI No.,Date,Time,Flow,Total\n,8/1/2023,8/1/2023 23:59,,0.00\n"
    row = parse_ashadeep_csv(
        text,
        "Flowmeter Data format Ashadeep society-BW 2.csv",
        timezone_name="UTC",
    )[0]
    assert row["device_id"] is None
    assert row["flow_rate"] is None
    assert row["total_volume"] == "0.00"
    assert row["timestamp"] == "2023-08-01T23:59:00+00:00"


def test_xlsx_preserves_numeric_strings():
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "fixture.xlsx"
        workbook = Workbook()
        sheet = workbook.active
        sheet.append(["device_id", "timestamp", "flow_rate", "total_volume", "status"])
        sheet.append(["PYTEST_XLSX", "2026-12-08T10:00:00+05:30", "1.230", "45.670", "U"])
        workbook.save(path)
        rows = parse_xlsx(path)
        assert rows[0]["device_id"] == "PYTEST_XLSX"
        assert rows[0]["flow_rate"] == "1.230"
        assert rows[0]["total_volume"] == "45.670"
