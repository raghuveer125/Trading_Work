"""
Layer 4b publisher contract for OI feature outputs.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
from typing import Any

from bdts.kafka.producer import MessageProducer
from bdts.processors.oi_engine import OIFeatureFrame


class OIFeaturePublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, frame: OIFeatureFrame) -> None:
        index_token = frame.index.lower()
        topic = f"market.{index_token}.oi_features"
        key = f"{frame.index}:{frame.expiry}:{frame.timestamp.isoformat()}"
        value = self._to_jsonable(asdict(frame))
        self._producer.publish(topic=topic, key=key, value=value)

    def _to_jsonable(self, value: Any) -> Any:
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, dict):
            return {str(k): self._to_jsonable(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._to_jsonable(v) for v in value]
        return value
