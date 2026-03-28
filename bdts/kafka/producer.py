"""
Layer 3 Kafka producer contracts and in-memory test implementation.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True)
class ProducerRecord:
    topic: str
    key: str
    value: dict[str, Any]


class MessageProducer(Protocol):
    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None: ...


class InMemoryProducer:
    """Simple producer used by tests and local dry-run flows."""

    def __init__(self) -> None:
        self._records: list[ProducerRecord] = []

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self._records.append(ProducerRecord(topic=topic, key=key, value=value))

    @property
    def records(self) -> tuple[ProducerRecord, ...]:
        return tuple(self._records)

    def clear(self) -> None:
        self._records.clear()
