"""
Layer 6 publisher contracts.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.lifecycle.manager import LifecycleDecision


class LifecyclePublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_decision(self, decision: LifecycleDecision) -> None:
        index_token = decision.index.lower()
        audit_topic = f"market.{index_token}.signals.audit"
        audit_key = f"{decision.signal_id}:{decision.decision}"
        self._producer.publish(topic=audit_topic, key=audit_key, value=dict(decision.audit_event))

        if decision.decision == "ALLOW":
            validated_topic = f"market.{index_token}.signals.validated"
            validated_key = decision.signal_id
            self._producer.publish(topic=validated_topic, key=validated_key, value=dict(decision.signal))

    def publish_many(self, decisions: list[LifecycleDecision]) -> int:
        for d in decisions:
            self.publish_decision(d)
        return len(decisions)

