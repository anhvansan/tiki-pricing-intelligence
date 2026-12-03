"""Offline unit tests for GitHub Actions CI workflow, dbt CI profile, and secret guard."""

from __future__ import annotations

from pathlib import Path

import yaml

from scripts.check_secrets import run_secret_scan, scan_file_paths, scan_text


def test_ci_workflow_structure_and_pinned_tools() -> None:
    ci_path = Path(".github/workflows/ci.yml")
    assert ci_path.exists()
    workflow = yaml.safe_load(ci_path.read_text(encoding="utf-8"))

    # PyYAML parses `on:` key either as "on" or boolean True in YAML 1.1
    triggers = workflow.get("on") or workflow.get(True)
    assert "push" in triggers
    assert "pull_request" in triggers
    assert workflow["permissions"] == {"contents": "read"}

    jobs = workflow["jobs"]
    assert set(jobs.keys()) == {"secret-scan", "python-lint-and-test", "dbt-and-sql-lint"}

    dbt_steps = "\n".join(str(step.get("run", "")) for step in jobs["dbt-and-sql-lint"]["steps"])
    assert "dbt-bigquery==1.9.0" in dbt_steps
    assert "sqlfluff==3.3.0" in dbt_steps
    assert "dbt parse --profiles-dir . --target ci" in dbt_steps

    parse_step = next(
        step
        for step in jobs["dbt-and-sql-lint"]["steps"]
        if "dbt parse" in str(step.get("run", ""))
    )
    assert parse_step["env"]["GCP_PROJECT_ID"] == "ci-dummy-project"


def test_dbt_profiles_contains_offline_ci_target() -> None:
    profiles = yaml.safe_load(Path("dbt_tiki/profiles.yml").read_text(encoding="utf-8"))
    outputs = profiles["tiki_bigquery"]["outputs"]
    assert "dev" in outputs
    assert "ci" in outputs
    assert outputs["ci"]["type"] == "bigquery"
    assert outputs["ci"]["method"] == "oauth"


def test_secret_guard_blocks_sensitive_files_and_patterns() -> None:
    flagged_paths = scan_file_paths(
        [
            ".env",
            ".env.example",
            "secrets/gcp_sa.json",
            "certs/server.pem",
            "src/common/config.py",
        ]
    )
    assert len(flagged_paths) == 3
    assert any(".env" in msg for msg in flagged_paths)
    assert any("secrets/gcp_sa.json" in msg for msg in flagged_paths)
    assert any("certs/server.pem" in msg for msg in flagged_paths)

    pk_line = "-----BEGIN " + "PRIVATE KEY-----"
    assert len(scan_text("src/foo.py", pk_line)) == 1

    sa_line = '{"type": "service_account", "project_id": "demo"}'
    assert len(scan_text("config/sa.json", sa_line)) == 1

    hook_url = "https://discord.com/api/webhooks/1234567890/abcdefghijklmnopqrstuvwxyz1234"
    assert len(scan_text("src/alerting/discord.py", hook_url)) == 1

    # Synthetic credentials inside tests/ are ignored by content scan
    assert scan_text("tests/unit/test_alerting.py", hook_url) == []

    # Current tracked files in repository must pass with 0 violations
    assert run_secret_scan() == []


def test_makefile_has_standard_targets_and_tab_recipes() -> None:
    makefile_text = Path("Makefile").read_text(encoding="utf-8")
    expected_targets = [
        "help",
        "lint",
        "format",
        "test",
        "secret-scan",
        "gcp-check",
        "bq-bench",
        "up",
        "down",
        "ui",
        "ui-down",
        "ui-local",
        "crawl",
        "validate-parquet",
        "load",
        "dbt-build",
        "dbt-test",
        "alert-test",
        "disk-report",
    ]
    for target in expected_targets:
        assert f"{target}:" in makefile_text

    # Every recipe line in Makefile must begin with a literal TAB character
    for line in makefile_text.splitlines():
        if line.startswith((" ", "\t")) and line.strip() and not line.lstrip().startswith("#"):
            assert line.startswith("\t"), f"Recipe line must start with TAB: {line!r}"
