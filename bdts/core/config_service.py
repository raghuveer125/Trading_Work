"""
Config Service — Layer 1

Loads base.yaml and merges the mode-specific override file (paper.yaml or live.yaml).
Provides typed dot-path access to all configuration values.

Usage:
    from bdts.core import ConfigService, SecretsManager

    cfg = ConfigService.load()          # reads BDTS_MODE env var
    cfg = ConfigService.load("paper")   # explicit mode

    max_pos = cfg.get_int("risk.max_positions_total")
    tz      = cfg.get("system.timezone")

    secrets = SecretsManager()
    token   = secrets.require("FYERS_APP_ID")   # raises if missing
"""
from __future__ import annotations

import copy
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from bdts.core.exceptions import (
    ConfigKeyMissingError,
    InvalidModeError,
    SecretNotFoundError,
)

# Path to config/ directory (sibling of bdts/)
_CONFIG_DIR = Path(__file__).resolve().parents[2] / "config"

_VALID_MODES = {"paper", "live"}

# Keys whose null value means the system MUST NOT start
_REQUIRED_NON_NULL = [
    "trading.mode",
    "broker.dry_run",
]


def _deep_merge(base: Dict, override: Dict) -> Dict:
    """
    Recursively merge override into base.
    Scalar values in override replace base values.
    Dict values are merged recursively.
    Returns a new dict; neither input is modified.
    """
    result = copy.deepcopy(base)
    for key, val in override.items():
        if isinstance(val, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], val)
        else:
            result[key] = val
    return result


def _get_nested(data: Dict, key_path: str) -> Any:
    """Retrieve a value from a nested dict using 'a.b.c' dot notation."""
    parts = key_path.split(".")
    node: Any = data
    for part in parts:
        if not isinstance(node, dict) or part not in node:
            return None
        node = node[part]
    return node


class ConfigService:
    """
    Immutable view of the merged configuration for the current run mode.

    Do not instantiate directly — use ConfigService.load().
    """

    def __init__(self, data: Dict, mode: str) -> None:
        self._data = data
        self._mode = mode

    # ── Factory ──────────────────────────────────────────────────────────────

    @classmethod
    def load(cls, mode: Optional[str] = None) -> "ConfigService":
        """
        Load and merge configuration.

        Parameters
        ----------
        mode : str, optional
            "paper" or "live". If not provided, reads BDTS_MODE environment
            variable. Raises InvalidModeError if neither is set or value is invalid.

        Raises
        ------
        InvalidModeError        BDTS_MODE not set or not 'paper'/'live'
        ConfigKeyMissingError   A required config key is null after merge
        FileNotFoundError       base.yaml or mode yaml not found
        """
        if mode is not None:
            resolved_mode = mode.strip().lower()
        else:
            resolved_mode = os.environ.get("BDTS_MODE", "").strip().lower()
        if resolved_mode not in _VALID_MODES:
            raise InvalidModeError(resolved_mode or "<empty>")

        base = cls._load_yaml("base.yaml")
        override = cls._load_yaml(f"{resolved_mode}.yaml")
        merged = _deep_merge(base, override)

        instance = cls(merged, resolved_mode)
        instance._validate_required_keys()
        return instance

    @staticmethod
    def _load_yaml(filename: str) -> Dict:
        path = _CONFIG_DIR / filename
        if not path.exists():
            raise FileNotFoundError(
                f"Config file not found: {path}\n"
                f"Expected config files at: {_CONFIG_DIR}"
            )
        with path.open("r") as f:
            return yaml.safe_load(f) or {}

    def _validate_required_keys(self) -> None:
        for key_path in _REQUIRED_NON_NULL:
            val = self.get(key_path)
            if val is None:
                raise ConfigKeyMissingError(key_path)

    # ── Access helpers ────────────────────────────────────────────────────────

    def get(self, key_path: str, default: Any = None) -> Any:
        """Get a config value by dot-path. Returns default if not found."""
        val = _get_nested(self._data, key_path)
        return default if val is None else val

    def get_str(self, key_path: str, default: str = "") -> str:
        return str(self.get(key_path, default))

    def get_int(self, key_path: str, default: int = 0) -> int:
        return int(self.get(key_path, default))

    def get_float(self, key_path: str, default: float = 0.0) -> float:
        return float(self.get(key_path, default))

    def get_bool(self, key_path: str, default: bool = False) -> bool:
        val = self.get(key_path, default)
        if isinstance(val, bool):
            return val
        return str(val).lower() in {"true", "1", "yes"}

    def get_list(self, key_path: str, default: Optional[List] = None) -> List:
        val = self.get(key_path, default or [])
        return val if isinstance(val, list) else [val]

    def require(self, key_path: str) -> Any:
        """Get a config value. Raises ConfigKeyMissingError if null or missing."""
        val = self.get(key_path)
        if val is None:
            raise ConfigKeyMissingError(key_path)
        return val

    @property
    def mode(self) -> str:
        return self._mode

    @property
    def is_paper(self) -> bool:
        return self._mode == "paper"

    @property
    def is_live(self) -> bool:
        return self._mode == "live"

    @property
    def dry_run(self) -> bool:
        return self.get_bool("broker.dry_run")

    @property
    def timezone(self) -> str:
        return self.get_str("system.timezone", "Asia/Kolkata")

    def as_dict(self) -> Dict:
        """Return a deep copy of the full merged config dict."""
        return copy.deepcopy(self._data)

    def __repr__(self) -> str:
        return f"ConfigService(mode={self._mode!r}, dry_run={self.dry_run})"


# ─────────────────────────────────────────────────────────────────────────────


class SecretsManager:
    """
    Reads secrets exclusively from environment variables.

    Secrets are NEVER stored in config files or on disk.
    All values are masked when logged (only first 4 chars shown).

    Required secrets (must be set before system starts):
        FYERS_APP_ID          Fyers API application ID
        FYERS_SECRET_KEY      Fyers API secret key
        FYERS_REDIRECT_URI    OAuth redirect URI
        BDTS_JWT_SECRET       JWT signing secret for API gateway
        REDIS_PASSWORD        Redis auth password (blank string if none)

    Optional secrets (needed only when feature is enabled):
        TELEGRAM_BOT_TOKEN    Telegram bot token (if notifications.telegram.enabled)
        TELEGRAM_CHAT_ID      Telegram chat ID for alerts
        DB_PASSWORD           Database password (if not using trust auth)
    """

    def __init__(self) -> None:
        # Eagerly validate all required secrets at startup
        self._validate_required()

    def _validate_required(self) -> None:
        for key in self.required_keys():
            if not os.environ.get(key, "").strip():
                raise SecretNotFoundError(key)

    @classmethod
    def required_keys(cls) -> List[str]:
        run_mode = os.environ.get("RUN_MODE", "LIVE").strip().upper() or "LIVE"
        required = ["BDTS_JWT_SECRET"]
        if run_mode == "LIVE":
            required = [
                "FYERS_APP_ID",
                "FYERS_SECRET_KEY",
                "FYERS_REDIRECT_URI",
                *required,
            ]
        return required

    def require(self, key: str) -> str:
        """
        Get a required secret. Raises SecretNotFoundError if not set.

        Parameters
        ----------
        key : str
            Environment variable name (e.g. 'FYERS_APP_ID')
        """
        val = os.environ.get(key, "").strip()
        if not val:
            raise SecretNotFoundError(key)
        return val

    def get(self, key: str, default: str = "") -> str:
        """Get an optional secret. Returns default if not set."""
        return os.environ.get(key, default).strip()

    @staticmethod
    def mask(value: str) -> str:
        """Return a masked version safe for logging (shows first 4 chars)."""
        if not value:
            return "<empty>"
        if len(value) <= 4:
            return "****"
        return value[:4] + "*" * (len(value) - 4)

    def masked(self, key: str) -> str:
        """Get a secret already masked — safe to include in log messages."""
        return self.mask(self.get(key))

    def __repr__(self) -> str:
        status = []
        for key in self.required_keys():
            val = os.environ.get(key, "")
            status.append(f"{key}={'set' if val else 'MISSING'}")
        return f"SecretsManager({', '.join(status)})"
