"""Anti-spam deduplication and cooldown state persistence for alerting."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.alerting.rules import AlertEvent


class AlertStateStore:
    """JSON-backed alert state store enforcing daily dedup and cooldown windows."""

    def __init__(self, state_path: Path) -> None:
        self.state_path = state_path
        self._daily_sent: dict[str, str] = {}
        self._cooldown_last_sent: dict[str, str] = {}
        self._load()

    def _load(self) -> None:
        if not self.state_path.exists():
            return
        try:
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self._daily_sent = {
                    str(k): str(v) for k, v in raw.get("daily_sent", {}).items()
                }
                self._cooldown_last_sent = {
                    str(k): str(v) for k, v in raw.get("cooldown_last_sent", {}).items()
                }
        except (OSError, json.JSONDecodeError):
            self._daily_sent = {}
            self._cooldown_last_sent = {}

    def should_send(
        self,
        event: AlertEvent,
        *,
        now_utc: datetime | None = None,
        cooldown_hours: int = 6,
    ) -> bool:
        """Return True iff `event` has not been sent for this date and is outside cooldown."""
        if event.dedup_key in self._daily_sent:
            return False

        last_ts_raw = self._cooldown_last_sent.get(event.cooldown_key)
        if last_ts_raw and cooldown_hours > 0:
            current = now_utc or datetime.now(UTC)
            if current.tzinfo is None:
                current = current.replace(tzinfo=UTC)
            last_ts = datetime.fromisoformat(last_ts_raw)
            if last_ts.tzinfo is None:
                last_ts = last_ts.replace(tzinfo=UTC)
            if current - last_ts < timedelta(hours=cooldown_hours):
                return False

        return True

    def mark_sent(self, event: AlertEvent, *, now_utc: datetime | None = None) -> None:
        """Record `event` as sent in both daily-dedup and cooldown maps."""
        ts = (now_utc or datetime.now(UTC)).isoformat()
        self._daily_sent[event.dedup_key] = ts
        self._cooldown_last_sent[event.cooldown_key] = ts

    def save(self) -> None:
        """Atomically persist state JSON to disk."""
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "daily_sent": self._daily_sent,
            "cooldown_last_sent": self._cooldown_last_sent,
        }
        tmp_path = self.state_path.with_suffix(".tmp")
        tmp_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        tmp_path.replace(self.state_path)
