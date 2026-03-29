"""
Layer 8 publisher contracts.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.risk.engine import RiskDecision


class RiskPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_decision(self, decision: RiskDecision) -> None:
        idx = decision.index.lower()
        audit_topic = f"market.{idx}.signals.audit"
        audit_key = (
            f"{decision.signal.get('strategy_name')}:{decision.signal.get('variant_id')}:"
            f"{decision.signal.get('symbol')}:{decision.signal.get('strike')}:"
            f"{decision.signal.get('timestamp')}"
        )
        self._producer.publish(topic=audit_topic, key=audit_key, value=dict(decision.audit_event))

        if decision.decision == "PASS" and decision.approved_signal is not None:
            topic = f"market.{idx}.signals.risk_validated"
            key = audit_key
            self._producer.publish(topic=topic, key=key, value=dict(decision.approved_signal))
            return

        if decision.decision == "BLOCK" and decision.breach_event is not None:
            topic = f"market.{idx}.risk.breach"
            key = audit_key
            self._producer.publish(topic=topic, key=key, value=dict(decision.breach_event))

    def publish_many(self, decisions: list[RiskDecision]) -> int:
        for d in decisions:
            self.publish_decision(d)
        return len(decisions)

