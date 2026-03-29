"""
Layer 13 event-driven support services hub.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from bdts.support.audit import AuditService
from bdts.support.notifications import NotificationService
from bdts.support.runtime_config import RuntimeConfigController
from bdts.support.scheduler import SchedulerService


@dataclass(frozen=True)
class SupportResult:
    notifications: tuple[dict[str, Any], ...]
    scheduler_events: tuple[dict[str, Any], ...]
    config_events: tuple[dict[str, Any], ...]
    audit_logs: tuple[dict[str, Any], ...]


class SupportServicesHub:
    """
    Event-bus listener pattern:
    - consumes topics
    - emits support outputs
    - no direct coupling to internal services
    """

    def __init__(
        self,
        notification_service: NotificationService | None = None,
        scheduler_service: SchedulerService | None = None,
        config_controller: RuntimeConfigController | None = None,
        audit_service: AuditService | None = None,
    ) -> None:
        self._notifications = notification_service or NotificationService()
        self._scheduler = scheduler_service or SchedulerService()
        self._config = config_controller or RuntimeConfigController()
        self._audit = audit_service or AuditService()

    def process_event(self, event: dict[str, Any]) -> SupportResult:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})

        notifications: list[dict[str, Any]] = []
        scheduler_events: list[dict[str, Any]] = []
        config_events: list[dict[str, Any]] = []
        audit_logs: list[dict[str, Any]] = []

        if stream == "system_event":
            note = self._notifications.build_notification(event)
            if note is not None:
                notifications.append(note)

        if stream == "scheduler_tick":
            ts = payload.get("timestamp", datetime.now(timezone.utc).isoformat())
            scheduler_events.extend(self._scheduler.on_tick(datetime.fromisoformat(str(ts).replace("Z", "+00:00"))))

        if stream == "config_reload":
            result = self._config.apply(dict(payload.get("config", {}) or {}))
            config_events.append(self._config.build_event(result))

        rec = self._audit.append(event)
        if rec is not None:
            audit_logs.append(rec)

        return SupportResult(
            notifications=tuple(notifications),
            scheduler_events=tuple(scheduler_events),
            config_events=tuple(config_events),
            audit_logs=tuple(audit_logs),
        )

