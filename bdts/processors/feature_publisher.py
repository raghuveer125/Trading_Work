"""
Publisher contract for Layer 4a feature outputs.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
from typing import Any

from bdts.kafka.producer import MessageProducer
from bdts.processors.feature_engine import FeatureFrame


class FeaturePublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, feature: FeatureFrame) -> None:
        index_token = feature.index.lower()
        topic = f"market.{index_token}.features.{feature.resolution}"
        key = f"{feature.index}:{feature.symbol}:{feature.resolution}:{feature.timestamp.isoformat()}"
        value = self._to_jsonable(asdict(feature))
        self._producer.publish(topic=topic, key=key, value=value)

    def publish_many(self, features: list[FeatureFrame]) -> int:
        for f in features:
            self.publish(f)
        return len(features)

    def _to_jsonable(self, value: Any) -> Any:
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, dict):
            return {str(k): self._to_jsonable(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._to_jsonable(v) for v in value]
        return value
