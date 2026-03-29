"""
Layer 13 Notification Service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


@dataclass(frozen=True)
class NotificationConfig:
    config_version: str
    info_enabled: bool
    warning_throttle_seconds: int
    dedupe_ttl_seconds: int


def default_notification_config() -> dict[str, Any]:
    return {
        "config_version": "support.v1",
        "info_enabled": False,
        "warning_throttle_seconds": 30,
        "dedupe_ttl_seconds": 60,
    }


class NotificationService:
    """
    Severity rules:
    - CRITICAL: immediate
    - WARNING: throttled
    - INFO: optional
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        raw = default_notification_config()
        if config:
            raw.update(config)
        self._cfg = NotificationConfig(
            config_version=str(raw.get("config_version", "support.unknown")),
            info_enabled=bool(raw.get("info_enabled", False)),
            warning_throttle_seconds=int(raw.get("warning_throttle_seconds", 30)),
            dedupe_ttl_seconds=int(raw.get("dedupe_ttl_seconds", 60)),
        )
        self._last_sent_at: dict[str, datetime] = {}

    @property
    def config_version(self) -> str:
        return self._cfg.config_version

    def build_notification(self, event: dict[str, Any]) -> dict[str, Any] | None:
        payload = dict(event.get("payload", {}) or {})
        severity = str(payload.get("severity", "INFO")).upper()
        message = str(payload.get("message", "")).strip()
        if not message or severity not in {"INFO", "WARNING", "CRITICAL"}:
            return None
        ts = _parse_ts(payload.get("timestamp", datetime.now(timezone.utc)))

        if severity == "INFO" and not self._cfg.info_enabled:
            return None

        dedupe_key = self._dedupe_key(severity, message)
        last = self._last_sent_at.get(dedupe_key)
        if last is not None:
            elapsed = (ts - last).total_seconds()
            if elapsed < self._cfg.dedupe_ttl_seconds:
                if severity == "WARNING" and elapsed < self._cfg.warning_throttle_seconds:
                    return None
                if severity in {"INFO", "CRITICAL"}:
                    return None
        self._last_sent_at[dedupe_key] = ts

        return {
            "timestamp": ts.astimezone(timezone.utc).isoformat(),
            "severity": severity,
            "message": message,
            "source_stream": str(event.get("stream", "")),
            "config_version": self._cfg.config_version,
            "channels": ["telegram", "sms"] if severity == "CRITICAL" else ["telegram"],
        }

    def _dedupe_key(self, severity: str, message: str) -> str:
        digest = hashlib.sha256(f"{severity}|{message}".encode("utf-8")).hexdigest()
        return digest

