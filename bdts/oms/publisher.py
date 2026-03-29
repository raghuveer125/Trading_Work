"""
Layer 10 publisher contracts.
"""
from __future__ import annotations

from bdts.kafka.producer import MessageProducer
from bdts.oms.engine import OMSResult


class OMSPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_result(self, index: str, result: OMSResult) -> None:
        idx = index.lower()
        for order_event in result.order_events:
            key = f"{order_event.get('order_id')}:{order_event.get('state')}:{order_event.get('timestamp')}"
            self._producer.publish(
                topic=f"market.{idx}.orders.events",
                key=key,
                value=dict(order_event),
            )
        for position_event in result.position_events:
            key = (
                f"{position_event.get('symbol')}:{position_event.get('strike')}:"
                f"{position_event.get('option_type')}:{position_event.get('timestamp')}"
            )
            self._producer.publish(
                topic=f"market.{idx}.positions.events",
                key=key,
                value=dict(position_event),
            )
        for audit in result.audit_events:
            key = f"{audit.get('decision')}:{audit.get('timestamp')}"
            self._producer.publish(
                topic=f"market.{idx}.orders.audit",
                key=key,
                value=dict(audit),
            )

