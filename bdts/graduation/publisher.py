"""
Layer 9 publisher contracts.
"""
from __future__ import annotations

from bdts.graduation.gate import GraduationDecision
from bdts.kafka.producer import MessageProducer


class GraduationPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_decision(self, decision: GraduationDecision) -> None:
        idx = decision.index.lower()
        lifecycle_topic = f"market.{idx}.strategy.lifecycle"
        audit_topic = f"market.{idx}.strategy.audit"
        key = (
            f"{decision.strategy_name}:{decision.variant_id}:"
            f"{decision.timestamp.isoformat()}"
        )
        self._producer.publish(topic=lifecycle_topic, key=key, value=dict(decision.lifecycle_event))
        self._producer.publish(topic=audit_topic, key=key, value=dict(decision.audit_event))

    def publish_many(self, decisions: list[GraduationDecision]) -> int:
        for d in decisions:
            self.publish_decision(d)
        return len(decisions)

