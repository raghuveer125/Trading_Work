"""
Layer 18 performance publisher contracts.
"""
from __future__ import annotations

from typing import Any

from bdts.kafka.producer import MessageProducer


class PerformancePublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_summary(self, summary: dict[str, Any]) -> None:
        key = (
            f"{summary.get('trading_day')}:{summary.get('strategy_name')}:"
            f"{summary.get('variant_id')}"
        )
        self._producer.publish(
            topic="system.performance.summary",
            key=key,
            value=dict(summary),
        )

    def publish_alerts(self, alerts: list[dict[str, Any]]) -> int:
        for alert in alerts:
            key = (
                f"{alert.get('trading_day')}:{alert.get('strategy_name')}:"
                f"{alert.get('variant_id')}:{alert.get('severity')}"
            )
            self._producer.publish(
                topic="system.performance.degradation",
                key=key,
                value=dict(alert),
            )
        return len(alerts)
