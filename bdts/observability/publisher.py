"""
Layer 17 observability publisher contracts.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.observability.service import ObservabilityResult


class ObservabilityPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, result: ObservabilityResult) -> None:
        for metric in result.metrics_events:
            key = f"{metric.get('layer')}:{metric.get('timestamp')}"
            self._producer.publish(topic="system.observability.metrics", key=key, value=dict(metric))
        for health in result.health_events:
            key = f"{health.get('status')}:{health.get('timestamp')}"
            self._producer.publish(topic="system.observability.health", key=key, value=dict(health))
        for alert in result.alert_events:
            key = f"{alert.get('severity')}:{alert.get('code')}:{alert.get('timestamp')}"
            self._producer.publish(topic="system.observability.alerts", key=key, value=dict(alert))
