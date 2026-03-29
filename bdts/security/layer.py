"""
Canonical Layer 15 integration:
authentication, authorization, trust-boundary enforcement, security audits.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import uuid
from typing import Any

from bdts.security.exceptions import AuthorizationError
from bdts.security.ip_whitelist import IPWhitelist
from bdts.security.jwt_service import JWTService
from bdts.security.rate_limiter import RateLimiter
from bdts.security.service_auth import ServiceAuthToken


_ROLE_ADMIN = "ADMIN"
_ROLE_OPERATOR = "OPERATOR"
_ROLE_READ_ONLY = "READ_ONLY"


def _normalize_role(raw: str) -> str:
    role = raw.strip().upper()
    if role == "VIEWER":
        return _ROLE_READ_ONLY
    if role == "OPERATOR":
        return _ROLE_OPERATOR
    if role == "SERVICE":
        return _ROLE_OPERATOR
    if role in {_ROLE_ADMIN, _ROLE_OPERATOR, _ROLE_READ_ONLY}:
        return role
    return role


def default_layer15_config() -> dict[str, Any]:
    return {
        "config_version": "layer15.v1",
        "trust_boundaries": {
            "external_enforce_ip_whitelist": True,
            "internal_require_service_token": True,
        },
        "rate_limit_per_minute": 120,
        "ip_whitelist": [],
        "rbac": {
            "ADMIN": ["*"],
            "OPERATOR": [
                "LIFECYCLE_CONTROL",
                "RECOVERY_CONTROL",
                "VIEW_DASHBOARD",
            ],
            "READ_ONLY": [
                "VIEW_DASHBOARD",
                "VIEW_METRICS",
                "VIEW_AUDIT",
            ],
        },
    }


@dataclass(frozen=True)
class SecurityConfig:
    config_version: str
    external_enforce_ip_whitelist: bool
    internal_require_service_token: bool
    rate_limit_per_minute: int
    ip_whitelist: list[str]
    rbac: dict[str, list[str]]


class SecurityConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer15_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer15_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> SecurityConfig:
        tb = self._raw["trust_boundaries"]
        return SecurityConfig(
            config_version=str(self._raw.get("config_version", "layer15.unknown")),
            external_enforce_ip_whitelist=bool(tb.get("external_enforce_ip_whitelist", True)),
            internal_require_service_token=bool(tb.get("internal_require_service_token", True)),
            rate_limit_per_minute=int(self._raw.get("rate_limit_per_minute", 120)),
            ip_whitelist=[str(x) for x in self._raw.get("ip_whitelist", [])],
            rbac={str(k).upper(): [str(a).upper() for a in v] for k, v in self._raw.get("rbac", {}).items()},
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if int(cfg.get("rate_limit_per_minute", 0)) <= 0:
            raise ValueError("rate_limit_per_minute must be > 0")
        if not isinstance(cfg.get("rbac", {}), dict):
            raise ValueError("rbac must be an object")


@dataclass(frozen=True)
class SecurityDecision:
    allowed: bool
    user_id: str
    role: str
    action: str
    resource: str
    decision: str
    reason: str
    correlation_id: str
    audit_event: dict[str, Any]


class SecurityLayer:
    """
    Lightweight enforcement layer for single-machine deployment:
    - strict security at external boundaries
    - fast authenticated checks for internal boundaries
    """

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        jwt_service: JWTService | None = None,
        service_auth: ServiceAuthToken | None = None,
    ) -> None:
        self._cfg_mgr = SecurityConfigManager(config)
        cfg = self._cfg_mgr.parsed
        self._jwt = jwt_service or JWTService()
        self._svc = service_auth or ServiceAuthToken()
        self._ip = IPWhitelist(cfg.ip_whitelist)
        self._rl = RateLimiter(limit_per_minute=cfg.rate_limit_per_minute)

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)
        cfg = self._cfg_mgr.parsed
        self._ip = IPWhitelist(cfg.ip_whitelist)
        self._rl = RateLimiter(limit_per_minute=cfg.rate_limit_per_minute)

    def authorize_external(
        self,
        *,
        jwt_token: str,
        client_ip: str,
        action: str,
        resource: str,
        correlation_id: str | None = None,
    ) -> SecurityDecision:
        cfg = self._cfg_mgr.parsed
        cid = correlation_id or self._correlation_id()
        action_u = action.upper()
        try:
            claims = self._jwt.verify(jwt_token)
            user = str(claims.get("sub", "")).strip() or "<unknown>"
            role = _normalize_role(str(claims.get("role", "")))
            if cfg.external_enforce_ip_whitelist:
                self._ip.check(client_ip)
            self._rl.check(client_ip)
            self._assert_role_allowed(role, action_u)
            return self._decision(
                allowed=True,
                user_id=user,
                role=role,
                action=action_u,
                resource=resource,
                reason="AUTH_SUCCESS",
                event_type="AUTH_SUCCESS",
                correlation_id=cid,
            )
        except Exception as exc:
            reason = self._reason_from_exception(exc)
            role = "<unknown>"
            user = "<unknown>"
            try:
                claims = self._jwt.verify(jwt_token)
                role = _normalize_role(str(claims.get("role", "")))
                user = str(claims.get("sub", "")) or "<unknown>"
            except Exception:
                pass
            return self._decision(
                allowed=False,
                user_id=user,
                role=role,
                action=action_u,
                resource=resource,
                reason=reason,
                event_type=reason,
                correlation_id=cid,
            )

    def authorize_internal(
        self,
        *,
        service_token: str,
        action: str,
        resource: str,
        correlation_id: str | None = None,
    ) -> SecurityDecision:
        cfg = self._cfg_mgr.parsed
        cid = correlation_id or self._correlation_id()
        action_u = action.upper()
        if not cfg.internal_require_service_token:
            return self._decision(
                allowed=True,
                user_id="internal",
                role=_ROLE_OPERATOR,
                action=action_u,
                resource=resource,
                reason="AUTH_SUCCESS",
                event_type="AUTH_SUCCESS",
                correlation_id=cid,
            )
        try:
            svc_name = self._svc.verify(service_token)
            role = _ROLE_OPERATOR
            self._assert_role_allowed(role, action_u)
            return self._decision(
                allowed=True,
                user_id=svc_name,
                role=role,
                action=action_u,
                resource=resource,
                reason="AUTH_SUCCESS",
                event_type="AUTH_SUCCESS",
                correlation_id=cid,
            )
        except Exception as exc:
            reason = self._reason_from_exception(exc)
            return self._decision(
                allowed=False,
                user_id="<service>",
                role="<unknown>",
                action=action_u,
                resource=resource,
                reason=reason,
                event_type=reason,
                correlation_id=cid,
            )

    def _assert_role_allowed(self, role: str, action: str) -> None:
        rbac = self._cfg_mgr.parsed.rbac
        allowed = rbac.get(role, [])
        if "*" in allowed or action in allowed:
            return
        raise AuthorizationError(action=action, role=role)

    def _decision(
        self,
        *,
        allowed: bool,
        user_id: str,
        role: str,
        action: str,
        resource: str,
        reason: str,
        event_type: str,
        correlation_id: str,
    ) -> SecurityDecision:
        decision = "ALLOW" if allowed else "DENY"
        evt = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "event_type": event_type,
            "user_id": user_id,
            "role": role,
            "action": action,
            "resource": resource,
            "decision": decision,
            "reason": reason,
            "correlation_id": correlation_id,
            "config_version": self._cfg_mgr.parsed.config_version,
        }
        return SecurityDecision(
            allowed=allowed,
            user_id=user_id,
            role=role,
            action=action,
            resource=resource,
            decision=decision,
            reason=reason,
            correlation_id=correlation_id,
            audit_event=evt,
        )

    def _reason_from_exception(self, exc: Exception) -> str:
        txt = str(exc).lower()
        if "expired" in txt:
            return "INVALID_TOKEN"
        if "authentication" in txt or "token" in txt:
            return "AUTH_FAILURE"
        if "rate limit" in txt:
            return "RATE_LIMIT_BLOCK"
        if "ip address not allowed" in txt:
            return "ACCESS_DENIED"
        if "access denied" in txt:
            return "ACCESS_DENIED"
        return "AUTH_FAILURE"

    def _correlation_id(self) -> str:
        return uuid.uuid4().hex


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out

