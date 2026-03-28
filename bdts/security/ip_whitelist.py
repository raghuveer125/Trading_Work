"""
IP Whitelist — Layer 2 (Security)

Checks whether a request IP is in the allowed list.
Supports exact IPs and CIDR ranges. Empty list disables whitelisting.

Usage:
    from bdts.security import IPWhitelist

    wl = IPWhitelist(["127.0.0.1", "192.168.1.0/24"])
    wl.check("192.168.1.50")   # passes silently
    wl.check("10.0.0.1")       # raises IPBlockedError
"""
from __future__ import annotations

import ipaddress
from typing import List, Sequence, Union

from bdts.security.exceptions import IPBlockedError

_Network = Union[ipaddress.IPv4Network, ipaddress.IPv6Network]


class IPWhitelist:
    """
    Per-request IP address checker.

    Rules:
    - Empty allowed list → whitelisting disabled (all IPs pass).
    - Exact matches are checked first (fast set lookup).
    - CIDR ranges are checked second.
    - IPv4 and IPv6 both supported.
    """

    def __init__(self, allowed: Sequence[str]) -> None:
        self._disabled = len(allowed) == 0
        self._exact: set[str] = set()
        self._networks: List[_Network] = []

        for entry in allowed:
            entry = entry.strip()
            if not entry:
                continue
            if "/" in entry:
                self._networks.append(ipaddress.ip_network(entry, strict=False))
            else:
                self._exact.add(entry)

    # ── Public API ────────────────────────────────────────────────────────────

    def is_allowed(self, ip: str) -> bool:
        """Return True if the IP is permitted (or whitelisting is disabled)."""
        if self._disabled:
            return True
        if ip in self._exact:
            return True
        try:
            addr = ipaddress.ip_address(ip)
            return any(addr in net for net in self._networks)
        except ValueError:
            return False

    def check(self, ip: str) -> None:
        """
        Assert that the IP is allowed. Raises IPBlockedError otherwise.

        Parameters
        ----------
        ip : str
            Client IP address string (IPv4 or IPv6).

        Raises
        ------
        IPBlockedError
        """
        if not self.is_allowed(ip):
            raise IPBlockedError(ip)

    @property
    def is_disabled(self) -> bool:
        """True when no allowed list was provided — all IPs pass."""
        return self._disabled
