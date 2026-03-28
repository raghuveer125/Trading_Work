"""
Publish validated market bundles from Layer 1/2 to Layer 3 topics.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime
from typing import Any

from bdts.ingestion.pipeline import ValidatedMarketBundle, ValidatedPayload
from bdts.kafka.producer import MessageProducer
from bdts.kafka.topic_mapper import KafkaTopicMapper


@dataclass(frozen=True)
class PublishSummary:
    raw_published: int
    validated_published: int
    rejected_published: int


class ValidatedMarketPublisher:
    def __init__(self, producer: MessageProducer, topics: KafkaTopicMapper | None = None) -> None:
        self._producer = producer
        self._topics = topics or KafkaTopicMapper()

    def publish_bundle(self, bundle: ValidatedMarketBundle) -> PublishSummary:
        raw_count = 0
        validated_count = 0
        rejected_count = 0

        for item in bundle.items:
            if item.passed and item.payload is not None:
                key = f"{bundle.index}:{item.stream}"
                payload_dict = self._to_jsonable(item.payload)
                envelope = {
                    "index": bundle.index,
                    "stream": item.stream,
                    "collected_at": bundle.collected_at.isoformat(),
                    "payload": payload_dict,
                }
                self._producer.publish(self._topics.raw_topic(item.stream), key=key, value=envelope)
                raw_count += 1

                validated_envelope = {
                    **envelope,
                    "validated_at": (item.report.validated_at.isoformat() if item.report.validated_at else None),
                    "validation": {"passed": True, "issues": []},
                }
                self._producer.publish(self._topics.validated_topic(item.stream), key=key, value=validated_envelope)
                validated_count += 1
            else:
                reject_event = self._build_reject_event(bundle, item)
                self._producer.publish(self._topics.rejected, key=f"{bundle.index}:{item.stream}", value=reject_event)
                rejected_count += 1

        return PublishSummary(
            raw_published=raw_count,
            validated_published=validated_count,
            rejected_published=rejected_count,
        )

    def _build_reject_event(self, bundle: ValidatedMarketBundle, item: ValidatedPayload) -> dict[str, Any]:
        issues = [
            {"code": i.code, "field": i.field, "message": i.message}
            for i in item.report.issues
        ]
        return {
            "index": bundle.index,
            "stream": item.stream,
            "collected_at": bundle.collected_at.isoformat(),
            "validated_at": (item.report.validated_at.isoformat() if item.report.validated_at else None),
            "reason": item.report.primary_reason or "validation.failed",
            "issues": issues,
        }

    def _to_jsonable(self, value: Any) -> Any:
        if is_dataclass(value):
            return self._to_jsonable(asdict(value))
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, dict):
            return {str(k): self._to_jsonable(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._to_jsonable(v) for v in value]
        return value
