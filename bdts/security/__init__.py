"""
Security Layer — Layer 2

Provides all security primitives used by the BDTS API gateway and
internal services. No business logic lives here — only gates.

Public API:
    JWTService          Issue and verify HS256 JWT tokens
    IPWhitelist         Check request IPs against an allowed list
    RateLimiter         Per-IP fixed-window request throttling
    CredentialFilter    Logging filter that masks secrets
    ServiceAuthToken    Short-lived HMAC tokens for internal services

Exceptions:
    SecurityError       Base for all security errors
    AuthenticationError Invalid / missing token
    TokenExpiredError   Token has passed its expiry
    IPBlockedError      IP not in whitelist
    RateLimitError      Request rate exceeded
    ServiceTokenError   Internal service token invalid
"""
from bdts.security.credential_filter import CredentialFilter, mask_secrets
from bdts.security.exceptions import (
    AuthenticationError,
    AuthorizationError,
    IPBlockedError,
    RateLimitError,
    SecurityError,
    ServiceTokenError,
    TokenExpiredError,
)
from bdts.security.ip_whitelist import IPWhitelist
from bdts.security.jwt_service import JWTService
from bdts.security.layer import (
    SecurityConfig,
    SecurityConfigManager,
    SecurityDecision,
    SecurityLayer,
    default_layer15_config,
)
from bdts.security.publisher import SecurityAuditPublisher
from bdts.security.rate_limiter import RateLimiter
from bdts.security.service_auth import ServiceAuthToken

__all__ = [
    # Services
    "JWTService",
    "IPWhitelist",
    "RateLimiter",
    "CredentialFilter",
    "ServiceAuthToken",
    "SecurityLayer",
    "SecurityAuditPublisher",
    "SecurityConfig",
    "SecurityConfigManager",
    "SecurityDecision",
    "default_layer15_config",
    "mask_secrets",
    # Exceptions
    "SecurityError",
    "AuthenticationError",
    "AuthorizationError",
    "TokenExpiredError",
    "IPBlockedError",
    "RateLimitError",
    "ServiceTokenError",
]
