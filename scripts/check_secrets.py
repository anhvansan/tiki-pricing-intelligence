"""Offline secret guard for local pre-commit checks and GitHub Actions CI (R6)."""

from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

FORBIDDEN_EXACT_NAMES: frozenset[str] = frozenset({".env", "gcp_sa.json"})
FORBIDDEN_SUFFIXES: tuple[str, ...] = (".pem", ".key", ".p12")
FORBIDDEN_PREFIXES: tuple[str, ...] = ("secrets/",)

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "private_key_block",
        re.compile(r"-----BEGIN (?:RSA )?PRIVATE KEY-----"),
    ),
    (
        "gcp_service_account_json",
        re.compile(r'"type"\s*:\s*"service_account"'),
    ),
    (
        "discord_webhook_url",
        re.compile(
            r"https://(?:ptb\.|canary\.)?discord(?:app)?\.com/api/webhooks/\d+/[A-Za-z0-9._-]{20,}"
        ),
    ),
)

SKIP_CONTENT_DIRS: tuple[str, ...] = ("tests/", ".git/")


def _normalize_rel_path(path: str) -> str:
    rel = path.replace("\\", "/")
    while rel.startswith("./"):
        rel = rel[2:]
    return rel


def scan_file_paths(paths: Sequence[str]) -> list[str]:
    """Flag tracked file paths that match forbidden secret filenames, suffixes, or prefixes."""
    violations: list[str] = []
    for raw_path in paths:
        rel = _normalize_rel_path(raw_path)
        name = rel.rsplit("/", 1)[-1]
        if name in FORBIDDEN_EXACT_NAMES:
            violations.append(f"Forbidden secret file tracked: {rel}")
            continue
        if any(rel.startswith(prefix) for prefix in FORBIDDEN_PREFIXES):
            violations.append(f"Forbidden directory file tracked: {rel}")
            continue
        if any(name.endswith(suffix) for suffix in FORBIDDEN_SUFFIXES):
            violations.append(f"Forbidden key/certificate file tracked: {rel}")
    return violations


def scan_text(rel_path: str, content: str) -> list[str]:
    """Scan text content for hardcoded private keys, SA JSON, or Discord webhooks."""
    rel = _normalize_rel_path(rel_path)
    if any(rel.startswith(prefix) for prefix in SKIP_CONTENT_DIRS):
        return []

    violations: list[str] = []
    for rule_name, pattern in SECRET_PATTERNS:
        if pattern.search(content):
            violations.append(f"Potential secret ({rule_name}) detected in {rel}")
    return violations


def list_tracked_files(repo_root: Path) -> list[str]:
    """Return git-tracked file paths relative to `repo_root`."""
    proc = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=repo_root,
        check=True,
        capture_output=True,
    )
    raw = proc.stdout.decode("utf-8", errors="replace")
    return [entry for entry in raw.split("\0") if entry]


def run_secret_scan(repo_root: Path | None = None) -> list[str]:
    """Scan all git-tracked files for forbidden filenames and leaked credentials."""
    root = repo_root or PROJECT_ROOT
    tracked = list_tracked_files(root)
    violations = scan_file_paths(tracked)

    for rel in tracked:
        norm = _normalize_rel_path(rel)
        if any(norm.startswith(prefix) for prefix in SKIP_CONTENT_DIRS):
            continue
        file_path = root / norm
        if not file_path.is_file():
            continue
        try:
            text = file_path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        violations.extend(scan_text(norm, text))

    return violations


def main() -> int:
    """CLI entrypoint returning 0 if clean, 1 if potential secrets are found."""
    violations = run_secret_scan()
    if violations:
        print("SECRET SCAN FAILED:")
        for item in violations:
            print(f"  - {item}")
        return 1
    print("Secret scan passed: 0 violations across tracked files.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
