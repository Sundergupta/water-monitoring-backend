import os

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


def test_historical_and_upload_migration_preserves_existing_rows(tmp_path, monkeypatch):
    database_path = tmp_path / "migration-test.sqlite"
    url = URL.create("sqlite", database=str(database_path)).render_as_string(hide_password=False)
    engine = create_engine(url)
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE devices (
                device_id TEXT PRIMARY KEY,
                device_name TEXT NOT NULL
            )
        """))
        connection.execute(text("""
            CREATE TABLE raw_files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_name TEXT NOT NULL,
                file_hash TEXT NOT NULL,
                source_type TEXT NOT NULL,
                processing_status TEXT,
                CONSTRAINT raw_files_source_type_check CHECK (source_type IN ('test', 'live')),
                CONSTRAINT raw_files_source_hash UNIQUE (source_type, file_hash)
            )
        """))
        connection.execute(text("""
            CREATE TABLE readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                flow_rate NUMERIC,
                total_volume NUMERIC,
                source_type TEXT NOT NULL,
                raw_file_id INTEGER,
                CONSTRAINT readings_source_type_check CHECK (source_type IN ('test', 'live')),
                CONSTRAINT readings_source_timestamp UNIQUE (device_id, recorded_at, source_type),
                FOREIGN KEY (device_id) REFERENCES devices(device_id),
                FOREIGN KEY (raw_file_id) REFERENCES raw_files(id)
            )
        """))
        connection.execute(text("INSERT INTO devices VALUES ('KEEP_1', 'Keep device')"))
        connection.execute(text("""
            INSERT INTO raw_files (file_name,file_hash,source_type,processing_status)
            VALUES ('keep.csv','hash-keep','test','processed')
        """))
        connection.execute(text("""
            INSERT INTO readings (device_id,recorded_at,flow_rate,total_volume,source_type,raw_file_id)
            VALUES ('KEEP_1','2026-12-01T10:00:00+05:30',1.230,45.670,'test',1)
        """))

    monkeypatch.setenv("DATABASE_URL", url)
    config = Config(os.path.join(os.path.dirname(__file__), "..", "alembic.ini"))
    command.upgrade(config, "20261216_03")

    with engine.begin() as connection:
        existing = connection.execute(text("""
            SELECT device_id,recorded_at,flow_rate,total_volume,source_type
            FROM readings WHERE device_id='KEEP_1'
        """)).one()
        assert tuple(existing) == ("KEEP_1", "2026-12-01T10:00:00+05:30", 1.23, 45.67, "test")
        connection.execute(text("""
            INSERT INTO raw_files (file_name,file_hash,source_type,processing_status)
            VALUES ('history.csv','hash-history','historical','processed')
        """))
        connection.execute(text("""
            INSERT INTO readings
                (device_id,recorded_at,flow_rate,total_volume,source_type,raw_file_id,source_row_number,source_data)
            VALUES
                ('KEEP_1','2023-08-01T23:59:00+05:30',0,0,'historical',2,2,'{"IMEI No.":"","Flow":"0","Total":"0"}')
        """))
        connection.execute(text("""
            INSERT INTO uploaded_files (file_name,file_hash,extension,size_bytes,processing_status)
            VALUES ('image.png',:hash,'.png',5,'registered')
        """), {"hash": "unsupported-image-hash"})
        upload_id = connection.execute(text(
            "SELECT id FROM uploaded_files WHERE file_hash='unsupported-image-hash'"
        )).scalar_one()
        connection.execute(text("""
            INSERT INTO uploaded_file_rows
                (uploaded_file_id,source_row_number,source_timestamp,device_label,raw_data)
            VALUES
                (:file_id,2,'8/1/2023 23:59','BW 1','{"IMEI No.":"","Flow":"","Total":"0.00"}')
        """), {"file_id": upload_id})
        with pytest.raises(Exception):
            with connection.begin_nested():
                connection.execute(text("""
                    INSERT INTO uploaded_file_rows
                        (uploaded_file_id,source_row_number,raw_data)
                    VALUES (:file_id,2,'{}')
                """), {"file_id": upload_id})
        with pytest.raises(Exception):
            with connection.begin_nested():
                connection.execute(text("""
                    INSERT INTO uploaded_files (file_name,file_hash,extension,size_bytes,processing_status)
                    VALUES ('renamed.png',:hash,'.png',5,'registered')
                """), {"hash": "unsupported-image-hash"})
        result = connection.execute(text("""
            SELECT flow_rate,total_volume,source_type,source_row_number,source_data
            FROM readings WHERE source_type='historical'
        """)).one()
        assert tuple(result[:4]) == (0, 0, "historical", 2)
        assert '"IMEI No.":""' in result[4]
