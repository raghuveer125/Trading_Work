"""
Credential Filter — Layer 2 (Security)

Python logging filter that scrubs secrets from every log record before it
is written to any handler. Attach once at root logger level.

Usage:
    import logging
    from bdts.security import CredentialFilter

    logging.getLogger().addFilter(CredentialFilter())
    logging.info("token=%s", "supersecret123")
    # → logs: token=****
"""
from __future__ import annotations

import logging
import re

# ── Patterns to mask ──────────────────────────────────────────────────────────
# Any of these key names followed by = or : and a value will be masked.
_SENSITIVE_KEYS = [
    "FYERS_APP_ID",
    "FYERS_SECRET_KEY",
    "FYERS_REDIRECT_URI",
    "BDTS_JWT_SECRET",
    "REDIS_PASSWORD",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID",
    "DB_PASSWORD",
    "access_token",
    "Authorization",
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
]

# Lowercase set for fast O(1) key lookup in dict args
_SENSITIVE_KEYS_LOWER: frozenset[str] = frozenset(k.lower() for k in _SENSITIVE_KEYS)

# Matches:  key=value  /  key="value"  /  key: value  /  key: "value"
# Captures: (key)(separator)(value_to_mask)
_MASK_RE = re.compile(
    r"("
    + "|".join(re.escape(k) for k in _SENSITIVE_KEYS)
    + r")"
    r'([=:\s]+["\']?)([^\s"\'&,}\]]{4,})',
    re.IGNORECASE,
)


def mask_secrets(text: str) -> str:
    """Replace sensitive values in a string with ****."""
    return _MASK_RE.sub(lambda m: m.group(1) + m.group(2) + "****", text)


class CredentialFilter(logging.Filter):
    """
    Logging filter that replaces secret values in every log record.

    Attach to the root logger or any specific logger/handler.
    Modifies the record in-place so all downstream handlers see the safe version.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        # Mask the format string / message
        record.msg = mask_secrets(str(record.msg))

        # Mask positional or keyword args used in % formatting
        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: ("****" if k.lower() in _SENSITIVE_KEYS_LOWER else mask_secrets(str(v)))
                    for k, v in record.args.items()
                }
            elif isinstance(record.args, (tuple, list)):
                record.args = tuple(mask_secrets(str(a)) for a in record.args)

        return True  # always pass the record through
