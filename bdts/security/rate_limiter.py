"""
Rate Limiter — Layer 2 (Security)

Fixed-window, per-IP rate limiter. Thread-safe.

Usage:
    from bdts.security import RateLimiter

    limiter = RateLimiter(limit_per_minute=120)
    limiter.check("192.168.1.1")   # passes if under limit
    limiter.check("192.168.1.1")   # raises RateLimitError once limit exceeded
"""
from __future__ import annotations

import time
from collections import defaultdict
from threading import Lock
from typing import Dict, Tuple

from bdts.security.exceptions import RateLimitError

# (window_start_monotonic, request_count)
_WindowState = Tuple[float, int]


class RateLimiter:
    """
    Per-IP fixed-window rate limiter (60-second window).

    Each IP gets its own counter. When 60 seconds pass since the window
    opened, the counter resets automatically on the next request.
    Thread-safe via a single lock.
    """

    def __init__(self, limit_per_minute: int) -> None:
        if limit_per_minute < 1:
            raise ValueError("limit_per_minute must be >= 1")
        self._limit = limit_per_minute
        self._windows: Dict[str, _WindowState] = defaultdict(lambda: (0.0, 0))
        self._lock = Lock()

    # ── Public API ────────────────────────────────────────────────────────────

    def check(self, ip: str) -> None:
        """
        Record one request for the IP and raise if limit is exceeded.

        Parameters
        ----------
        ip : str
            Client IP address.

        Raises
        ------
        RateLimitError
        """
        with self._lock:
            now = time.monotonic()
            window_start, count = self._windows[ip]

            if now - window_start >= 60.0:
                # New window — reset counter to 1
                self._windows[ip] = (now, 1)
            else:
                count += 1
                if count > self._limit:
                    raise RateLimitError(ip, self._limit)
                self._windows[ip] = (window_start, count)

    def reset(self, ip: str) -> None:
        """
        Reset the counter for a specific IP.
        Used in tests and after a successful rate-limit penalty period.
        """
        with self._lock:
            self._windows.pop(ip, None)

    def get_count(self, ip: str) -> int:
        """Return the current request count for an IP (0 if no window open)."""
        with self._lock:
            window_start, count = self._windows[ip]
            now = time.monotonic()
            if now - window_start >= 60.0:
                return 0
            return count

    @property
    def limit(self) -> int:
        """Configured requests-per-minute limit."""
        return self._limit
