from __future__ import annotations

import os

from bdts.core import ConfigService

_VALID_RUN_MODES = {"LIVE", "REPLAY", "SIMULATION"}


def normalize_run_mode(value: str | None) -> str:
    candidate = (value or "").strip().upper()
    if candidate in _VALID_RUN_MODES:
        return candidate
    return "LIVE"


def current_run_mode(cfg: ConfigService | None = None) -> str:
    env_value = os.environ.get("RUN_MODE")
    if env_value:
        return normalize_run_mode(env_value)
    if cfg is not None:
        return normalize_run_mode(cfg.get_str("runtime.run_mode", "LIVE"))
    return "LIVE"
