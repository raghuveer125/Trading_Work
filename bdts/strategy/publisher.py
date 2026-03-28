"""
Layer 5 publisher contract for raw strategy signals.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
from typing import Any

from bdts.kafka.producer import MessageProducer
from bdts.strategy.engine import StrategySignal


class StrategySignalPublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish(self, signal: StrategySignal, index: str) -> None:
        idx = index.lower()
        topic = f"market.{idx}.signals.raw"
        key = (
            f"{signal.strategy_name}:{signal.symbol}:{signal.strike}:"
            f"{signal.option_type}:{signal.signal_type}:{signal.timestamp.isoformat()}"
        )
        value = self._to_jsonable(asdict(signal))
        self._producer.publish(topic=topic, key=key, value=value)

    def publish_many(self, signals: list[StrategySignal], index: str) -> int:
        for s in signals:
            self.publish(s, index=index)
        return len(signals)

    def _to_jsonable(self, value: Any) -> Any:
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, dict):
            return {str(k): self._to_jsonable(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._to_jsonable(v) for v in value]
        return value

