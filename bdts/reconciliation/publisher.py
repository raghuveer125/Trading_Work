"""
Layer 11 reconciliation publisher contracts.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.reconciliation.service import ReconciliationResult


class ReconciliationPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, index: str, result: ReconciliationResult) -> None:
        idx = index.lower()
        for audit in result.audits:
            key = f"{audit.get('entity_type')}:{audit.get('entity_id')}:{audit.get('issue_type')}:{audit.get('timestamp')}"
            self._producer.publish(topic=f"market.{idx}.reconciliation.audit", key=key, value=dict(audit))
        for breach in result.breaches:
            key = f"{breach.get('entity_type')}:{breach.get('entity_id')}:{breach.get('issue_type')}:{breach.get('timestamp')}"
            self._producer.publish(topic=f"market.{idx}.reconciliation.breach", key=key, value=dict(breach))

