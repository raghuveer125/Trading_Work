"""
Service Auth Token — Layer 2 (Security)

Short-lived HMAC-SHA256 tokens for internal service-to-service communication.
No broker or external dependency — uses BDTS_JWT_SECRET from environment.

Token format (colon-separated):
    <service_name>:<issued_ts>:<expires_ts>:<hmac_hex>

Usage:
    from bdts.security import ServiceAuthToken

    svc = ServiceAuthToken(expiry_seconds=300)
    token = svc.issue("candle-processor")
    name  = svc.verify(token)   # → "candle-processor"
"""
from __future__ import annotations

import hashlib
import hmac
import os
import time

from bdts.security.exceptions import AuthenticationError, TokenExpiredError

_SEP = ":"
_DEFAULT_EXPIRY_SECONDS = 300  # 5 minutes


class ServiceAuthToken:
    """
    Issues and verifies short-lived tokens for internal service identity.

    The token is a signed string — no database lookup required.
    Signature uses HMAC-SHA256 keyed with BDTS_JWT_SECRET.
    """

    def __init__(self, expiry_seconds: int = _DEFAULT_EXPIRY_SECONDS) -> None:
        secret = os.environ.get("BDTS_JWT_SECRET", "").strip()
        if not secret:
            raise EnvironmentError(
                "BDTS_JWT_SECRET is not set. Cannot initialise ServiceAuthToken."
            )
        self._secret = secret.encode()
        self._expiry = expiry_seconds

    # ── Public API ────────────────────────────────────────────────────────────

    def issue(self, service_name: str) -> str:
        """
        Issue a time-limited token for a named internal service.

        Parameters
        ----------
        service_name : str
            Logical name of the calling service (e.g. 'candle-processor').

        Returns
        -------
        str
            Token string safe to pass in an HTTP header.
        """
        now = int(time.time())
        expires_at = now + self._expiry
        body = f"{service_name}{_SEP}{now}{_SEP}{expires_at}"
        sig = self._sign(body)
        return f"{body}{_SEP}{sig}"

    def verify(self, token: str) -> str:
        """
        Verify the token and return the service name.

        Parameters
        ----------
        token : str
            Token previously issued by issue().

        Returns
        -------
        str
            The service name embedded in the token.

        Raises
        ------
        TokenExpiredError       Token has passed its expiry timestamp.
        AuthenticationError     Token is malformed or HMAC does not match.
        """
        parts = token.split(_SEP, 3)
        if len(parts) != 4:
            raise AuthenticationError("malformed service token")

        service_name, issued_str, expires_str, provided_sig = parts

        try:
            expires_at = int(expires_str)
        except ValueError:
            raise AuthenticationError("malformed service token timestamp")

        if int(time.time()) > expires_at:
            raise TokenExpiredError()

        body = f"{service_name}{_SEP}{issued_str}{_SEP}{expires_str}"
        expected_sig = self._sign(body)

        if not hmac.compare_digest(expected_sig, provided_sig):
            raise AuthenticationError("service token signature mismatch")

        return service_name

    # ── Internal ──────────────────────────────────────────────────────────────

    def _sign(self, body: str) -> str:
        return hmac.new(self._secret, body.encode(), hashlib.sha256).hexdigest()
