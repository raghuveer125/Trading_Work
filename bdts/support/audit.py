"""
Layer 13 append-only immutable audit service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Any


@dataclass(frozen=True)
class AuditConfig:
    schema_version: str


def default_audit_config() -> dict[str, Any]:
    return {"schema_version": "audit.v1"}


class AuditService:
    """
    Write-only append-only audit log.
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        raw = default_audit_config()
        if config:
            raw.update(config)
        self._cfg = AuditConfig(schema_version=str(raw.get("schema_version", "audit.unknown")))
        self._entries: list[dict[str, Any]] = []
        self._seen_event_ids: set[str] = set()

    @property
    def entries(self) -> tuple[dict[str, Any], ...]:
        return tuple(self._entries)

    def append(self, event: dict[str, Any]) -> dict[str, Any] | None:
        event_id = self._event_id(event)
        if event_id in self._seen_event_ids:
            return None
        self._seen_event_ids.add(event_id)
        rec = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "schema_version": self._cfg.schema_version,
            "event_id": event_id,
            "stream": str(event.get("stream", "")),
            "payload": dict(event.get("payload", {}) or {}),
        }
        self._entries.append(rec)
        return rec

    def _event_id(self, event: dict[str, Any]) -> str:
        stream = str(event.get("stream", ""))
        payload = dict(event.get("payload", {}) or {})
        raw = f"{stream}|{repr(sorted(payload.items()))}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

