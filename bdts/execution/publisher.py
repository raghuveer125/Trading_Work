"""
Layer 12 execution publisher contracts.
"""
from __future__ import annotations

from bdts.execution.service import ExecutionResult
from bdts.kafka.producer import MessageProducer


class ExecutionPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, index: str, result: ExecutionResult) -> None:
        idx = index.lower()
        for event in result.events:
            stream = str(event.get("stream", ""))
            payload = dict(event.get("payload", {}) or {})
            ts = payload.get("timestamp", "")
            if stream == "execution_update":
                topic = f"market.{idx}.execution.events"
                key = f"{payload.get('order_id')}:{payload.get('state')}:{ts}"
            elif stream == "broker_order":
                topic = f"market.{idx}.broker.orders"
                key = f"{payload.get('order_id')}:{payload.get('state')}:{ts}"
            elif stream == "broker_execution":
                topic = f"market.{idx}.broker.executions"
                key = f"{payload.get('execution_id')}:{ts}"
            else:
                continue
            self._producer.publish(topic=topic, key=key, value=payload)

        for audit in result.audits:
            ts = str(audit.get("timestamp", ""))
            key = f"{audit.get('decision')}:{audit.get('order_id', '')}:{ts}"
            self._producer.publish(topic=f"market.{idx}.execution.audit", key=key, value=dict(audit))

