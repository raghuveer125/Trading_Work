"""
Layer 19 publisher contracts.
"""
from __future__ import annotations

from typing import Any

from bdts.kafka.producer import MessageProducer


class FyersAuthPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_auth_event(self, event: dict[str, Any]) -> None:
        key = f"{event.get('action','')}:{event.get('ok','')}"
        self._producer.publish(topic="system.auth.events", key=key, value=dict(event))

    def publish_health(self, health: dict[str, Any]) -> None:
        key = f"{health.get('service','fyers_auth')}:{health.get('status','unknown')}"
        self._producer.publish(topic="system.auth.health", key=key, value=dict(health))

    def publish_halt(self, reason: str, now_iso: str) -> None:
        self._producer.publish(
            topic="system.auth.events",
            key=f"halt:{reason}",
            value={
                "timestamp": now_iso,
                "event_type": "TRADING_HALT",
                "reason_code": reason,
                "service": "fyers_auth",
            },
        )
