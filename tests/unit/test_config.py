"""Unit tests for `src.common.config`."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.common.config import Settings, get_settings, load_yaml_config


def test_settings_defaults_without_env_file() -> None:
    """Settings should initialize cleanly with safe defaults when no `.env` exists."""
    settings = Settings(_env_file=None)

    assert settings.data_root == Path("/mnt/d/docker_data/tiki_intel")
    assert settings.gcp_project_id == "tiki-price-intel-dev"
    assert settings.bq_location == "asia-southeast1"
    assert settings.alert_dry_run is True
    assert settings.discord_webhook_url is None
    assert settings.bq_datasets == {
        "raw": "tiki_dev_raw",
        "staging": "tiki_dev_staging",
        "intermediate": "tiki_dev_intermediate",
        "marts": "tiki_dev_marts",
    }


def test_settings_env_override_and_secret_masking(monkeypatch: pytest.MonkeyPatch) -> None:
    """Environment variables should override defaults and mask sensitive tokens."""
    monkeypatch.setenv("GCP_PROJECT_ID", "tiki-prod-123")
    monkeypatch.setenv("BQ_DATASET_PREFIX", "tiki_prod")
    monkeypatch.setenv(
        "DISCORD_WEBHOOK_URL",
        "https://discord.com/api/webhooks/12345/super-secret-webhook",
    )
    monkeypatch.setenv("ALERT_DRY_RUN", "false")

    settings = Settings(_env_file=None)

    assert settings.gcp_project_id == "tiki-prod-123"
    assert settings.bq_datasets["marts"] == "tiki_prod_marts"
    assert settings.alert_dry_run is False
    assert settings.discord_webhook_url is not None
    assert (
        settings.discord_webhook_url.get_secret_value()
        == "https://discord.com/api/webhooks/12345/super-secret-webhook"
    )
    assert "super-secret-webhook" not in repr(settings)
    assert "super-secret-webhook" not in str(settings)


def test_settings_reads_dotenv_file(tmp_path: Path) -> None:
    """Settings should load values from a provided `.env` file."""
    env_file = tmp_path / ".env"
    env_file.write_text(
        "GCS_BUCKET_NAME=custom-bucket\n"
        "BQ_LOCATION=US\n"
        "DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/999/abc\n",
        encoding="utf-8",
    )

    settings = Settings(_env_file=env_file)

    assert settings.gcs_bucket_name == "custom-bucket"
    assert settings.bq_location == "US"
    assert settings.discord_webhook_url is not None
    assert (
        settings.discord_webhook_url.get_secret_value()
        == "https://discord.com/api/webhooks/999/abc"
    )


def test_get_settings_is_cached() -> None:
    """get_settings should return a cached singleton instance."""
    get_settings.cache_clear()
    first = get_settings()
    second = get_settings()
    assert first is second
    get_settings.cache_clear()


def test_load_yaml_config_valid_and_empty(tmp_path: Path) -> None:
    """load_yaml_config should parse YAML mappings and handle empty files safely."""
    valid_file = tmp_path / "crawler.yaml"
    valid_file.write_text("rate_limit_rps: 2\ntimeout_sec: 10\n", encoding="utf-8")

    empty_file = tmp_path / "empty.yaml"
    empty_file.write_text("", encoding="utf-8")

    assert load_yaml_config("crawler.yaml", config_dir=tmp_path) == {
        "rate_limit_rps": 2,
        "timeout_sec": 10,
    }
    assert load_yaml_config("empty.yaml", config_dir=tmp_path) == {}


def test_load_yaml_config_errors(tmp_path: Path) -> None:
    """load_yaml_config should raise clear errors on missing files or non-dict roots."""
    list_file = tmp_path / "bad.yaml"
    list_file.write_text("- item1\n- item2\n", encoding="utf-8")

    with pytest.raises(FileNotFoundError, match="Config file not found"):
        load_yaml_config("missing.yaml", config_dir=tmp_path)

    with pytest.raises(ValueError, match="Expected YAML mapping"):
        load_yaml_config("bad.yaml", config_dir=tmp_path)
