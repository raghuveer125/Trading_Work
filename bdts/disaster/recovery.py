"""
Canonical Layer 14: Disaster Recovery Service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


@dataclass(frozen=True)
class RecoveryCheckpoint:
    service: str
    topic: str
    partition: int
    offset: int
    state_hash: str
    timestamp: datetime


@dataclass(frozen=True)
class RecoveryConfig:
    config_version: str
    max_processed_cache: int


def default_layer14_config() -> dict[str, Any]:
    return {
        "config_version": "layer14.v1",
        "max_processed_cache": 100000,
    }


class RecoveryConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer14_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = dict(self._raw)
        merged.update(config or {})
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> RecoveryConfig:
        return RecoveryConfig(
            config_version=str(self._raw.get("config_version", "layer14.unknown")),
            max_processed_cache=int(self._raw.get("max_processed_cache", 100000)),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if int(cfg.get("max_processed_cache", 0)) <= 0:
            raise ValueError("max_processed_cache must be > 0")


@dataclass(frozen=True)
class RecoveryResult:
    recovery_events: tuple[dict[str, Any], ...]
    audit_events: tuple[dict[str, Any], ...]


class DisasterRecoveryService:
    """
    Responsibilities:
    - checkpoint state progress
    - deterministic replay with dedupe
    - emergency stop/resume
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = RecoveryConfigManager(config)
        self._checkpoints: dict[tuple[str, str, int], RecoveryCheckpoint] = {}
        self._processed_event_ids: list[str] = []
        self._processed_set: set[str] = set()
        self._emergency_stopped = False
        self._recovery_active = False

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> RecoveryResult:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        now = _parse_ts(payload.get("timestamp", datetime.now(timezone.utc)))

        if stream == "checkpoint_update":
            return self._on_checkpoint_update(payload, now)
        if stream == "recovery_control":
            return self._on_control(payload, now)
        if stream == "recovery_replay":
            return self._on_replay(payload, now)
        if stream == "recovery_startup":
            return self._on_startup(payload, now)
        return RecoveryResult(recovery_events=(), audit_events=())

    def _on_checkpoint_update(self, payload: dict[str, Any], now: datetime) -> RecoveryResult:
        service = str(payload.get("service", "")).strip()
        topic = str(payload.get("topic", "")).strip()
        partition = int(payload.get("partition", 0) or 0)
        offset = int(payload.get("offset", -1))
        state_hash = str(payload.get("state_hash", "")).strip()
        if not service or not topic or offset < 0 or not state_hash:
            return RecoveryResult(recovery_events=(), audit_events=())

        key = (service, topic, partition)
        prev = self._checkpoints.get(key)
        if prev is not None and offset < prev.offset:
            audit = {
                "timestamp": now.astimezone(timezone.utc).isoformat(),
                "event": "CHECKPOINT_REJECTED",
                "reason": "OFFSET_REGRESSION",
                "service": service,
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "previous_offset": prev.offset,
                "config_version": self._cfg_mgr.parsed.config_version,
            }
            return RecoveryResult(recovery_events=(), audit_events=(audit,))

        self._checkpoints[key] = RecoveryCheckpoint(
            service=service,
            topic=topic,
            partition=partition,
            offset=offset,
            state_hash=state_hash,
            timestamp=now,
        )
        evt = {
            "timestamp": now.astimezone(timezone.utc).isoformat(),
            "event": "CHECKPOINT_SAVED",
            "service": service,
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "state_hash": state_hash,
            "config_version": self._cfg_mgr.parsed.config_version,
        }
        return RecoveryResult(recovery_events=(evt,), audit_events=(dict(evt),))

    def _on_control(self, payload: dict[str, Any], now: datetime) -> RecoveryResult:
        command = str(payload.get("command", "")).strip().upper()
        if command == "EMERGENCY_STOP":
            self._emergency_stopped = True
        elif command == "RESUME":
            self._emergency_stopped = False
        elif command == "START_RECOVERY":
            self._recovery_active = True
        elif command == "COMPLETE_RECOVERY":
            self._recovery_active = False
        else:
            return RecoveryResult(recovery_events=(), audit_events=())

        evt = {
            "timestamp": now.astimezone(timezone.utc).isoformat(),
            "event": "RECOVERY_CONTROL",
            "command": command,
            "emergency_stopped": self._emergency_stopped,
            "recovery_active": self._recovery_active,
            "config_version": self._cfg_mgr.parsed.config_version,
        }
        return RecoveryResult(recovery_events=(evt,), audit_events=(dict(evt),))

    def _on_replay(self, payload: dict[str, Any], now: datetime) -> RecoveryResult:
        event_id = str(payload.get("event_id", "")).strip()
        if not event_id:
            return RecoveryResult(recovery_events=(), audit_events=())
        if self._emergency_stopped:
            audit = {
                "timestamp": now.astimezone(timezone.utc).isoformat(),
                "event": "REPLAY_BLOCKED",
                "reason": "EMERGENCY_STOP_ACTIVE",
                "event_id": event_id,
                "config_version": self._cfg_mgr.parsed.config_version,
            }
            return RecoveryResult(recovery_events=(), audit_events=(audit,))
        if event_id in self._processed_set:
            audit = {
                "timestamp": now.astimezone(timezone.utc).isoformat(),
                "event": "REPLAY_SKIPPED",
                "reason": "DUPLICATE_EVENT",
                "event_id": event_id,
                "config_version": self._cfg_mgr.parsed.config_version,
            }
            return RecoveryResult(recovery_events=(), audit_events=(audit,))

        self._remember_processed(event_id)
        replayed = {
            "timestamp": now.astimezone(timezone.utc).isoformat(),
            "event": "REPLAY_APPLIED",
            "event_id": event_id,
            "stream": str(payload.get("stream", "")),
            "topic": str(payload.get("topic", "")),
            "partition": int(payload.get("partition", 0) or 0),
            "offset": int(payload.get("offset", -1)),
            "config_version": self._cfg_mgr.parsed.config_version,
        }
        return RecoveryResult(recovery_events=(replayed,), audit_events=(dict(replayed),))

    def _on_startup(self, payload: dict[str, Any], now: datetime) -> RecoveryResult:
        _ = payload
        # deterministic startup summary from persisted checkpoints.
        checkpoints = [
            {
                "service": c.service,
                "topic": c.topic,
                "partition": c.partition,
                "offset": c.offset,
                "state_hash": c.state_hash,
            }
            for c in sorted(self._checkpoints.values(), key=lambda x: (x.service, x.topic, x.partition))
        ]
        evt = {
            "timestamp": now.astimezone(timezone.utc).isoformat(),
            "event": "RECOVERY_STARTUP_SUMMARY",
            "checkpoints": checkpoints,
            "emergency_stopped": self._emergency_stopped,
            "recovery_active": self._recovery_active,
            "config_version": self._cfg_mgr.parsed.config_version,
        }
        return RecoveryResult(recovery_events=(evt,), audit_events=(dict(evt),))

    def _remember_processed(self, event_id: str) -> None:
        cfg = self._cfg_mgr.parsed
        self._processed_set.add(event_id)
        self._processed_event_ids.append(event_id)
        if len(self._processed_event_ids) <= cfg.max_processed_cache:
            return
        oldest = self._processed_event_ids.pop(0)
        self._processed_set.discard(oldest)

