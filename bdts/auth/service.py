"""
Canonical Layer 19: Fyers Auth lifecycle service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

try:  # pragma: no cover - optional runtime dep path
    import pytz
except Exception:  # pragma: no cover
    pytz = None

from bdts.runtime.mode import normalize_run_mode


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


class FyersAuthClient(Protocol):
    def validate_token(self, access_token: str) -> bool: ...

    def refresh_token(self, refresh_token: str | None) -> tuple[str, str | None, datetime] | None: ...

    def login(self) -> tuple[str, str | None, datetime] | None: ...


class TokenStore(Protocol):
    def read(self) -> dict[str, Any] | None: ...

    def write(self, token_data: dict[str, Any], ttl_seconds: int) -> None: ...


class InMemoryTokenStore:
    def __init__(self) -> None:
        self._data: dict[str, Any] | None = None

    def read(self) -> dict[str, Any] | None:
        return dict(self._data) if self._data is not None else None

    def write(self, token_data: dict[str, Any], ttl_seconds: int) -> None:
        _ = ttl_seconds
        self._data = dict(token_data)


class RedisTokenStore:
    def __init__(self, redis_client: Any, key: str = "auth:fyers_token") -> None:
        self._redis = redis_client
        self._key = key

    def read(self) -> dict[str, Any] | None:
        raw = self._redis.get(self._key)
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        import json

        return json.loads(raw)

    def write(self, token_data: dict[str, Any], ttl_seconds: int) -> None:
        import json

        self._redis.set(self._key, json.dumps(token_data, separators=(",", ":"), ensure_ascii=False), ex=int(ttl_seconds))


@dataclass(frozen=True)
class FyersAuthConfig:
    config_version: str
    refresh_buffer_minutes: int
    token_ttl_seconds: int
    pre_market_login_hhmm: str
    timezone: str
    halt_on_invalid_token: bool


def default_layer19_config() -> dict[str, Any]:
    return {
        "config_version": "layer19.v1",
        "refresh_buffer_minutes": 30,
        "token_ttl_seconds": 86400,
        "pre_market_login_hhmm": "08:50",
        "timezone": "Asia/Kolkata",
        "halt_on_invalid_token": True,
    }


class FyersAuthConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer19_config()
        if config:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = dict(default_layer19_config())
        merged.update(config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> FyersAuthConfig:
        return FyersAuthConfig(
            config_version=str(self._raw.get("config_version", "layer19.unknown")),
            refresh_buffer_minutes=int(self._raw.get("refresh_buffer_minutes", 30)),
            token_ttl_seconds=int(self._raw.get("token_ttl_seconds", 86400)),
            pre_market_login_hhmm=str(self._raw.get("pre_market_login_hhmm", "08:50")),
            timezone=str(self._raw.get("timezone", "Asia/Kolkata")),
            halt_on_invalid_token=bool(self._raw.get("halt_on_invalid_token", True)),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if int(cfg.get("refresh_buffer_minutes", 0)) < 1:
            raise ValueError("refresh_buffer_minutes must be >= 1")
        if int(cfg.get("token_ttl_seconds", 0)) < 60:
            raise ValueError("token_ttl_seconds must be >= 60")
        hhmm = str(cfg.get("pre_market_login_hhmm", ""))
        if ":" not in hhmm:
            raise ValueError("pre_market_login_hhmm must be HH:MM")
        h, m = hhmm.split(":", 1)
        if not (h.isdigit() and m.isdigit()):
            raise ValueError("pre_market_login_hhmm must be HH:MM")
        if not (0 <= int(h) <= 23 and 0 <= int(m) <= 59):
            raise ValueError("pre_market_login_hhmm invalid time")


class FyersAuthService:
    """
    Handles token lifecycle and auth health contract.
    """

    def __init__(
        self,
        auth_client: FyersAuthClient,
        token_store: TokenStore,
        config: dict[str, Any] | None = None,
    ) -> None:
        self._client = auth_client
        self._store = token_store
        self._cfg_mgr = FyersAuthConfigManager(config)
        self._last_halt_reason = ""
        self._last_login_day: str | None = None

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def ensure_market_data_access(self, now: datetime | None = None) -> dict[str, Any]:
        now_ts = now or datetime.now(timezone.utc)
        cfg = self._cfg_mgr.parsed
        token_data = self._store.read() or {}
        access_token = str(token_data.get("access_token", "")).strip()
        refresh_token = str(token_data.get("refresh_token", "")).strip() or None
        expires_at_raw = token_data.get("expires_at")
        expires_at = _parse_ts(expires_at_raw) if expires_at_raw else None

        must_refresh = (
            not access_token
            or expires_at is None
            or (expires_at - now_ts) <= timedelta(minutes=cfg.refresh_buffer_minutes)
        )
        if not must_refresh and access_token:
            if self._client.validate_token(access_token):
                return {
                    "ok": True,
                    "access_token": access_token,
                    "action": "VALID",
                    "halt_trading": False,
                    "alert": None,
                }
            must_refresh = True

        if must_refresh:
            refreshed = self._client.refresh_token(refresh_token)
            if refreshed is not None:
                token, new_refresh, new_expiry = refreshed
                self._persist(token, new_refresh, new_expiry, cfg.token_ttl_seconds)
                return {
                    "ok": True,
                    "access_token": token,
                    "action": "REFRESHED",
                    "halt_trading": False,
                    "alert": None,
                }

            logged_in = self._client.login()
            if logged_in is not None:
                token, new_refresh, new_expiry = logged_in
                self._persist(token, new_refresh, new_expiry, cfg.token_ttl_seconds)
                return {
                    "ok": True,
                    "access_token": token,
                    "action": "LOGIN",
                    "halt_trading": False,
                    "alert": None,
                }

            self._last_halt_reason = "INVALID_TOKEN"
            return {
                "ok": False,
                "access_token": "",
                "action": "HALT",
                "halt_trading": bool(cfg.halt_on_invalid_token),
                "alert": {
                    "severity": "CRITICAL",
                    "message": "Fyers token invalid. Trading halted.",
                    "reason_code": "INVALID_TOKEN",
                },
            }

        return {
            "ok": False,
            "access_token": "",
            "action": "HALT",
            "halt_trading": bool(cfg.halt_on_invalid_token),
            "alert": {
                "severity": "CRITICAL",
                "message": "Fyers auth unknown state.",
                "reason_code": "AUTH_UNKNOWN",
            },
        }

    def should_trigger_pre_market_login(self, now: datetime | None = None) -> bool:
        cfg = self._cfg_mgr.parsed
        now_ts = now or datetime.now(timezone.utc)
        local_dt = _to_timezone(now_ts, cfg.timezone)
        hhmm = local_dt.strftime("%H:%M")
        today = local_dt.date().isoformat()
        if hhmm != cfg.pre_market_login_hhmm:
            return False
        if self._last_login_day == today:
            return False
        self._last_login_day = today
        return True

    def health(self, now: datetime | None = None) -> dict[str, Any]:
        now_ts = now or datetime.now(timezone.utc)
        run_mode = normalize_run_mode(__import__("os").environ.get("RUN_MODE"))
        if run_mode != "LIVE":
            return {
                "timestamp": now_ts.isoformat(),
                "service": "fyers_auth",
                "status": "healthy",
                "reason": f"BYPASSED_{run_mode}",
                "expires_at": "",
                "has_access_token": False,
                "config_version": self._cfg_mgr.parsed.config_version,
                "endpoint": "/health/auth",
            }
        token_data = self._store.read() or {}
        access_token = str(token_data.get("access_token", "")).strip()
        expires_at_raw = token_data.get("expires_at")
        expires_at = _parse_ts(expires_at_raw) if expires_at_raw else None
        valid = bool(access_token) and bool(expires_at) and (expires_at > now_ts) and self._client.validate_token(access_token)
        status = "healthy" if valid else "down"
        reason = "" if valid else (self._last_halt_reason or "TOKEN_INVALID")
        return {
            "timestamp": now_ts.isoformat(),
            "service": "fyers_auth",
            "status": status,
            "reason": reason,
            "expires_at": expires_at.isoformat() if expires_at else "",
            "has_access_token": bool(access_token),
            "config_version": self._cfg_mgr.parsed.config_version,
            "endpoint": "/health/auth",
        }

    def _persist(self, access_token: str, refresh_token: str | None, expires_at: datetime, ttl_seconds: int) -> None:
        payload = {
            "access_token": access_token,
            "refresh_token": refresh_token or "",
            "expires_at": expires_at.astimezone(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        self._store.write(payload, ttl_seconds=ttl_seconds)


def _to_timezone(value: datetime, tz_name: str) -> datetime:
    if pytz is None:
        return value.astimezone(timezone.utc)
    try:
        tz = pytz.timezone(tz_name)
    except Exception:
        tz = pytz.UTC
    return value.astimezone(tz)
