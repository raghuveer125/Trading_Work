"""
Layer 13 runtime config integration with safe reload.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass(frozen=True)
class ConfigApplyResult:
    applied: bool
    config_version: str
    message: str
    active_config: dict[str, Any]


class RuntimeConfigController:
    """
    Safe reload contract:
    - validate before apply
    - keep last known good on failure
    """

    def __init__(self, initial_config: dict[str, Any] | None = None) -> None:
        self._active = dict(initial_config or {"config_version": "support.v1"})
        self._last_good = dict(self._active)

    @property
    def active_config(self) -> dict[str, Any]:
        return dict(self._active)

    def apply(self, incoming: dict[str, Any]) -> ConfigApplyResult:
        candidate = dict(self._active)
        candidate.update(incoming or {})
        ok, err = self._validate(candidate)
        if ok:
            self._active = candidate
            self._last_good = dict(candidate)
            return ConfigApplyResult(
                applied=True,
                config_version=str(candidate.get("config_version", "support.unknown")),
                message="CONFIG_APPLIED",
                active_config=dict(candidate),
            )
        self._active = dict(self._last_good)
        return ConfigApplyResult(
            applied=False,
            config_version=str(self._active.get("config_version", "support.unknown")),
            message=f"CONFIG_REJECTED:{err}",
            active_config=dict(self._active),
        )

    def build_event(self, result: ConfigApplyResult) -> dict[str, Any]:
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "applied": result.applied,
            "config_version": result.config_version,
            "message": result.message,
        }

    def _validate(self, cfg: dict[str, Any]) -> tuple[bool, str]:
        if "config_version" not in cfg or not str(cfg["config_version"]).strip():
            return False, "missing config_version"
        # keep validation generic but strict enough for safe runtime updates.
        if "notifications" in cfg and not isinstance(cfg["notifications"], dict):
            return False, "notifications must be object"
        if "scheduler" in cfg and not isinstance(cfg["scheduler"], dict):
            return False, "scheduler must be object"
        if "audit" in cfg and not isinstance(cfg["audit"], dict):
            return False, "audit must be object"
        return True, ""

