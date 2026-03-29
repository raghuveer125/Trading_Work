"""
Layer 13 Scheduler Service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class SchedulerConfig:
    config_version: str
    timezone: str
    trading_start: str
    trading_end: str
    daily_reset: str
    healthcheck_interval_minutes: int


def default_scheduler_config() -> dict:
    return {
        "config_version": "support.v1",
        "timezone": "Asia/Kolkata",
        "trading_start": "09:15",
        "trading_end": "15:30",
        "daily_reset": "08:50",
        "healthcheck_interval_minutes": 30,
    }


class SchedulerService:
    """
    Timezone-aware and trading-calendar aware scheduler.
    Trading calendar baseline: weekdays (Mon-Fri).
    """

    def __init__(self, config: dict | None = None) -> None:
        raw = default_scheduler_config()
        if config:
            raw.update(config)
        self._cfg = SchedulerConfig(
            config_version=str(raw["config_version"]),
            timezone=str(raw["timezone"]),
            trading_start=str(raw["trading_start"]),
            trading_end=str(raw["trading_end"]),
            daily_reset=str(raw["daily_reset"]),
            healthcheck_interval_minutes=int(raw["healthcheck_interval_minutes"]),
        )
        self._seen: set[str] = set()

    def on_tick(self, ts: datetime) -> list[dict]:
        local = ts.astimezone(ZoneInfo(self._cfg.timezone))
        if local.weekday() >= 5:
            return []
        hhmm = f"{local.hour:02d}:{local.minute:02d}"
        day = local.date().isoformat()
        out: list[dict] = []

        out.extend(self._once_per_key(day, hhmm, self._cfg.daily_reset, "DAILY_RESET", local))
        out.extend(self._once_per_key(day, hhmm, self._cfg.trading_start, "MARKET_OPEN_ROUTINE", local))
        out.extend(self._once_per_key(day, hhmm, self._cfg.trading_end, "MARKET_CLOSE_ROUTINE", local))

        if local.minute % self._cfg.healthcheck_interval_minutes == 0:
            key = f"{day}:HEALTHCHECK:{local.hour:02d}:{local.minute:02d}"
            if key not in self._seen:
                self._seen.add(key)
                out.append(
                    {
                        "timestamp": local.astimezone(ZoneInfo("UTC")).isoformat(),
                        "event": "HEALTHCHECK",
                        "timezone": self._cfg.timezone,
                        "config_version": self._cfg.config_version,
                    }
                )
        return out

    def _once_per_key(self, day: str, hhmm: str, trigger: str, name: str, local: datetime) -> list[dict]:
        if hhmm != trigger:
            return []
        key = f"{day}:{name}"
        if key in self._seen:
            return []
        self._seen.add(key)
        return [
            {
                "timestamp": local.astimezone(ZoneInfo("UTC")).isoformat(),
                "event": name,
                "timezone": self._cfg.timezone,
                "config_version": self._cfg.config_version,
            }
        ]

