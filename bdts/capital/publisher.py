"""
Layer 7 publisher contracts.
"""
from __future__ import annotations

from bdts.capital.allocator import CapitalDecision
from bdts.kafka.producer import MessageProducer


class CapitalPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_decision(self, decision: CapitalDecision) -> None:
        idx = decision.index.lower()
        audit_topic = f"market.{idx}.capital.audit"
        audit_key = f"{decision.strategy_name}:{decision.variant_id}:{decision.audit_event.get('timestamp')}"
        self._producer.publish(topic=audit_topic, key=audit_key, value=dict(decision.audit_event))

        if decision.decision == "ALLOCATE" and decision.sized_signal is not None:
            sized_topic = f"market.{idx}.signals.sized"
            sized_key = (
                f"{decision.strategy_name}:{decision.variant_id}:"
                f"{decision.sized_signal.get('symbol')}:{decision.sized_signal.get('strike')}:"
                f"{decision.sized_signal.get('timestamp')}"
            )
            self._producer.publish(topic=sized_topic, key=sized_key, value=dict(decision.sized_signal))

    def publish_many(self, decisions: list[CapitalDecision]) -> int:
        for d in decisions:
            self.publish_decision(d)
        return len(decisions)

