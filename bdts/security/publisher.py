"""
Layer 15 security audit publisher.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.security.layer import SecurityDecision


class SecurityAuditPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, decision: SecurityDecision) -> None:
        key = f"{decision.audit_event.get('event_type')}:{decision.correlation_id}:{decision.audit_event.get('timestamp')}"
        self._producer.publish(topic="system.security.audit", key=key, value=dict(decision.audit_event))

