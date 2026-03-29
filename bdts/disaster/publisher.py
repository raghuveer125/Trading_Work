"""
Layer 14 disaster recovery publisher contracts.
"""
from __future__ import annotations

from bdts.disaster.recovery import RecoveryResult
from bdts.kafka.producer import MessageProducer


class DisasterRecoveryPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, result: RecoveryResult) -> None:
        for ev in result.recovery_events:
            key = f"{ev.get('event')}:{ev.get('timestamp')}"
            self._producer.publish(topic="system.recovery.events", key=key, value=dict(ev))
        for audit in result.audit_events:
            key = f"{audit.get('event')}:{audit.get('timestamp')}"
            self._producer.publish(topic="system.recovery.audit", key=key, value=dict(audit))

