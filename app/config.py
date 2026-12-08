from functools import lru_cache
import os
from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


def _default_data_root(platform_name: str = os.name) -> Path:
    if platform_name == "nt":
        return Path(r"C:\WaterMonitoring")
    return Path(os.getenv("XDG_DATA_HOME", Path.home() / ".local" / "share")) / "water-monitoring"


_DATA_ROOT = _default_data_root()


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
    session_secret: str = ""
    backend_mode: str = "python"
    authorized_test_filename: str = ""
    database_file_registry_enabled: bool = False
    data_timezone: str = "Asia/Kolkata"
    ashadeep_device_bw1: str = ""
    ashadeep_device_bw2: str = ""
    ashadeep_device_bw3: str = ""

    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[1] / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
