"""
Layer 13 publisher for support outputs.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.support.service import SupportResult


class SupportPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, result: SupportResult) -> None:
        for n in result.notifications:
            key = f"{n.get('severity')}:{n.get('timestamp')}"
            self._producer.publish(topic="system.notifications", key=key, value=dict(n))
        for s in result.scheduler_events:
            key = f"{s.get('event')}:{s.get('timestamp')}"
            self._producer.publish(topic="system.scheduler.events", key=key, value=dict(s))
        for c in result.config_events:
            key = f"{c.get('config_version')}:{c.get('timestamp')}"
            self._producer.publish(topic="system.config.events", key=key, value=dict(c))
        for a in result.audit_logs:
            key = f"{a.get('event_id')}:{a.get('timestamp')}"
            self._producer.publish(topic="system.audit.logs", key=key, value=dict(a))

