"""
Canonical Layer 20: API Gateway + Frontend backend contracts.
"""

from bdts.api.app import GatewayState, create_app

__all__ = [
    "create_app",
    "GatewayState",
]
