"""Security-specific exceptions for Bhoomi Daksh Trading System."""
from bdts.core.exceptions import BDTSError


class SecurityError(BDTSError):
    """Base for all security errors."""


class AuthenticationError(SecurityError):
    """Raised when a JWT token is missing, invalid, or malformed."""

    def __init__(self, reason: str = "invalid token") -> None:
        super().__init__(f"Authentication failed: {reason}")
        self.reason = reason


class TokenExpiredError(AuthenticationError):
    """Raised when a JWT token has expired."""

    def __init__(self) -> None:
        super().__init__(reason="token has expired")


class IPBlockedError(SecurityError):
    """Raised when a request originates from a non-whitelisted IP address."""

    def __init__(self, ip: str) -> None:
        super().__init__(f"IP address not allowed: {ip}")
        self.ip = ip


class RateLimitError(SecurityError):
    """Raised when a client exceeds the allowed request rate."""

    def __init__(self, ip: str, limit: int) -> None:
        super().__init__(f"Rate limit exceeded for {ip}: max {limit} requests/min")
        self.ip = ip
        self.limit = limit


class ServiceTokenError(AuthenticationError):
    """Raised when an internal service-to-service token is invalid."""

    def __init__(self, reason: str = "invalid service token") -> None:
        super().__init__(reason=reason)


class AuthorizationError(SecurityError):
    """Raised when an authenticated role is not allowed for an action."""

    def __init__(self, action: str, role: str) -> None:
        super().__init__(f"Access denied for role '{role}' on action '{action}'")
        self.action = action
        self.role = role
