"""
JWT Service — Layer 2 (Security)

Issues and verifies JWT tokens for the BDTS API gateway.
Signing secret is read exclusively from the BDTS_JWT_SECRET environment variable.

Usage:
    from bdts.security import JWTService

    svc = JWTService(expiry_minutes=60)
    token = svc.issue(subject="operator1", role="operator")
    payload = svc.verify(token)   # → {"sub": "operator1", "role": "operator", ...}
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from jose import ExpiredSignatureError, JWTError, jwt

from bdts.security.exceptions import AuthenticationError, TokenExpiredError

_ALGORITHM = "HS256"


class JWTService:
    """
    Issues and verifies HS256-signed JWT tokens.

    Token payload contains:
        sub   — subject (user ID or service name)
        role  — "operator", "viewer", or "service"
        iat   — issued-at timestamp
        exp   — expiry timestamp
    """

    def __init__(self, expiry_minutes: int = 60) -> None:
        self._secret = os.environ.get("BDTS_JWT_SECRET", "").strip()
        if not self._secret:
            raise EnvironmentError(
                "BDTS_JWT_SECRET is not set. Cannot initialise JWTService."
            )
        self._expiry_minutes = expiry_minutes

    # ── Token issuance ────────────────────────────────────────────────────────

    def issue(
        self,
        subject: str,
        role: str = "operator",
        expiry_minutes: Optional[int] = None,
    ) -> str:
        """
        Issue a signed JWT token.

        Parameters
        ----------
        subject : str
            Who this token identifies (user ID or service name).
        role : str
            Role claim — "operator", "viewer", or "service".
        expiry_minutes : int, optional
            Override the instance default expiry.

        Returns
        -------
        str
            Signed JWT token string.
        """
        minutes = expiry_minutes if expiry_minutes is not None else self._expiry_minutes
        now = datetime.now(timezone.utc)
        payload: Dict[str, Any] = {
            "sub": subject,
            "role": role,
            "iat": now,
            "exp": now + timedelta(minutes=minutes),
        }
        return jwt.encode(payload, self._secret, algorithm=_ALGORITHM)

    # ── Token verification ────────────────────────────────────────────────────

    def verify(self, token: str) -> Dict[str, Any]:
        """
        Verify and decode a JWT token.

        Returns
        -------
        dict
            Decoded payload: {"sub": ..., "role": ..., "iat": ..., "exp": ...}

        Raises
        ------
        TokenExpiredError       Token has expired.
        AuthenticationError     Token is invalid or malformed.
        """
        try:
            payload = jwt.decode(token, self._secret, algorithms=[_ALGORITHM])
            return payload
        except ExpiredSignatureError:
            raise TokenExpiredError()
        except JWTError as exc:
            raise AuthenticationError(str(exc)) from exc

    def get_subject(self, token: str) -> str:
        """Verify token and return the subject (sub) claim."""
        return self.verify(token)["sub"]

    def get_role(self, token: str) -> str:
        """Verify token and return the role claim."""
        return self.verify(token).get("role", "")
