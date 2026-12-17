from functools import lru_cache
import os
from pathlib import Path
from typing import Any
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _default_data_root(platform_name: str = os.name) -> Path:
    if platform_name == "nt":
        return Path(r"C:\WaterMonitoring")
    return Path(os.getenv("XDG_DATA_HOME", Path.home() / ".local" / "share")) / "water-monitoring"


_DATA_ROOT = _default_data_root()


class SensorParameterMapping(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    code: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
    column: str = Field(min_length=1, max_length=128)
    unit: str | None = Field(default=None, max_length=64)
    unit_column: str | None = Field(default=None, min_length=1, max_length=128)
    calibration_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("column", "unit_column", mode="before")
    @classmethod
    def strip_column_names(cls, value: str | None) -> str | None:
        return value.strip() if isinstance(value, str) else value

    @field_validator("unit", mode="before")
    @classmethod
    def strip_unit(cls, value: str | None) -> str | None:
        if not isinstance(value, str):
            return value
        normalized = value.strip()
        return normalized or None


class Settings(BaseSettings):
    database_url: str | None = None
    worker_database_url: str | None = None
    api_database_url: str | None = None
    incoming_dir: Path = _DATA_ROOT / "incoming"
    processed_dir: Path = _DATA_ROOT / "processed"
    failed_dir: Path = _DATA_ROOT / "failed"
    log_dir: Path = _DATA_ROOT / "logs"
    state_db: Path = Path(__file__).resolve().parents[1] / "data" / "worker.db"
    shutdown_marker: Path = Path(__file__).resolve().parents[1] / ".worker.shutdown"
    max_file_bytes: int = 50 * 1024 * 1024
    stable_for_seconds: float = 30
    scan_interval_seconds: float = 5
    local_admin_username: str = "admin"
    local_admin_password: str = ""
    service_token: str = ""
    python_scope_secret: str = ""
    assertion_replay_database_url: str | None = None
    alert_database_url: str | None = None
    session_secret: str = ""
    backend_mode: str = "python"
    authorized_test_filename: str = ""
    database_file_registry_enabled: bool = False
    data_timezone: str = "Asia/Kolkata"
    ashadeep_device_bw1: str = ""
    ashadeep_device_bw2: str = ""
    ashadeep_device_bw3: str = ""
    raw_storage_dir: Path = _DATA_ROOT / "raw-archive"
    ingestion_queue_db: Path = Path(__file__).resolve().parents[1] / "data" / "ingestion_queue.sqlite"
    ingestion_pipeline_mode: str = "python"
    ingestion_queue_backend: str = "sqlite"
    ingestion_checkpoint_dir: Path = Path(__file__).resolve().parents[1] / "data" / "ingestion_checkpoints"
    ingestion_environment_id: str = "default"
    ingestion_chunk_size: int = 50000
    ingestion_lease_seconds: int = 300
    sensor_parameter_mappings: list[SensorParameterMapping] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_sensor_parameter_mappings(self) -> "Settings":
        codes = [mapping.code for mapping in self.sensor_parameter_mappings]
        columns = [mapping.column for mapping in self.sensor_parameter_mappings]
        if len(set(codes)) != len(codes):
            raise ValueError("Sensor parameter mapping codes must be unique")
        if len(set(columns)) != len(columns):
            raise ValueError("Sensor parameter mapping columns must be unique")
        return self

    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[1] / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
