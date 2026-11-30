"""Centralized application settings and YAML config loader."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_DIR = PROJECT_ROOT / "config"


class Settings(BaseSettings):
    """Typed environment settings loaded from `.env` and OS environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    data_root: Path = Field(default=Path("/mnt/d/docker_data/tiki_intel"))
    gcp_project_id: str = "tiki-price-intel-dev"
    gcs_bucket_name: str = "tiki-price-intel-raw"
    google_application_credentials: str = "/opt/airflow/secrets/gcp_sa.json"
    bq_location: str = "asia-southeast1"
    bq_dataset_prefix: str = "tiki_dev"
    tiki_delivery_zone: str = '{"city":"Hồ Chí Minh","district":"Quận 1"}'
    telegram_bot_token: SecretStr | None = Field(default=None)
    telegram_chat_id: str | None = None
    alert_dry_run: bool = True

    @property
    def bq_datasets(self) -> dict[str, str]:
        """Return BigQuery dataset names derived from the configured prefix."""
        prefix = self.bq_dataset_prefix.rstrip("_")
        return {
            "raw": f"{prefix}_raw",
            "staging": f"{prefix}_staging",
            "intermediate": f"{prefix}_intermediate",
            "marts": f"{prefix}_marts",
        }


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()


def load_yaml_config(filename: str, config_dir: Path | None = None) -> dict[str, Any]:
    """Load a YAML configuration mapping from `config_dir` (defaults to `config/`)."""
    target_dir = config_dir or DEFAULT_CONFIG_DIR
    config_path = target_dir / filename
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)

    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected YAML mapping in {config_path}, got {type(data).__name__}")
    return data
