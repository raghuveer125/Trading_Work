"""
Canonical Layer 3 Tests — Message Bus (Kafka).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from bdts.ingestion import IngestionPipeline
from bdts.kafka import InMemoryProducer, KafkaTopicMapper, ValidatedMarketPublisher
from bdts.validation import ValidationService


class _ConnectorOK:
    def get_quote(self, symbol: str):
        return {
            "symbol": symbol,
            "ltp": 22500.0,
            "bid": 22499.8,
            "ask": 22500.2,
            "change": 15.0,
            "ltq": 100,
            "timestamp": 1711600000,
        }

    def get_option_chain(self, index: str):
        return {
            "timestamp": 1711600000,
            "underlying_ltp": 22500.0,
            "contracts": [
                {
                    "symbol": f"{index}22500CE",
                    "strike": 22500,
                    "side": "CE",
                    "ltp": 110.0,
                    "oi": 2000,
                    "oich": 100,
                    "volume": 1500,
                    "volume_delta": 250,
                    "iv": 15.5,
                    "delta": 0.5,
                    "gamma": 0.02,
                    "theta": -3.0,
                    "vega": 8.0,
                    "expiry": "2026-04-02",
                }
            ],
        }

    def get_vix(self):
        return {"vix": 13.2, "timestamp": 1711600000}

    def get_futures(self, index: str):
        return {"symbol": f"{index}-FUT", "last_price": 22520.0, "underlying_ltp": 22500.0, "timestamp": 1711600000}

    def get_history(self, symbol: str, resolution: str, count: int):
        return []


class _ConnectorRejectsQuote(_ConnectorOK):
    def get_quote(self, symbol: str):
        payload = super().get_quote(symbol)
        payload["ltp"] = 0.0
        return payload


def _now() -> datetime:
    return datetime.fromtimestamp(1711600010, tz=timezone.utc)


class _FlakyProducer(InMemoryProducer):
    def __init__(self, fail_first_n: int):
        super().__init__()
        self._remaining_failures = fail_first_n

    def publish(self, topic: str, key: str, value: dict[str, Any]):
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise RuntimeError("temporary broker error")
        super().publish(topic=topic, key=key, value=value)


class TestLayer3Kafka:
    def test_topic_mapper_from_config(self):
        mapper = KafkaTopicMapper.from_topics_dict(
            {
                "market_quotes": "q.topic",
                "market_option_chain": "oc.topic",
                "market_vix": "v.topic",
                "market_futures": "f.topic",
                "market_validated": "mv",
                "market_rejected": "mr",
            }
        )
        assert mapper.raw_topic("quote") == "q.topic"
        assert mapper.raw_topic("option_chain") == "oc.topic"
        assert mapper.validated_topic("quote") == "mv.quote"
        assert mapper.rejected == "mr"

    def test_publish_bundle_all_valid(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorOK(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index("NIFTY50", "NSE:NIFTY50-INDEX", now=_now())

        producer = InMemoryProducer()
        publisher = ValidatedMarketPublisher(producer=producer, topics=KafkaTopicMapper())
        summary = publisher.publish_bundle(bundle)

        assert summary.raw_published == 4
        assert summary.validated_published == 4
        assert summary.rejected_published == 0
        assert len(producer.records) == 8
        assert any(r.topic == "market.quotes" for r in producer.records)
        assert any(r.topic == "market.validated.quote" for r in producer.records)

    def test_publish_bundle_routes_rejections(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorRejectsQuote(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index("NIFTY50", "NSE:NIFTY50-INDEX", now=_now())

        producer = InMemoryProducer()
        publisher = ValidatedMarketPublisher(producer=producer)
        summary = publisher.publish_bundle(bundle)

        assert summary.raw_published == 3
        assert summary.validated_published == 3
        assert summary.rejected_published == 1

        rejected = [r for r in producer.records if r.topic == "market.rejected"]
        assert len(rejected) == 1
        assert rejected[0].value["stream"] == "quote"
        assert rejected[0].value["reason"] in {"price.zero_or_negative", "validation.input_error"}

    def test_publish_bundle_uses_retry_and_reports_metrics(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorOK(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index("NIFTY50", "NSE:NIFTY50-INDEX", now=_now())

        producer = _FlakyProducer(fail_first_n=2)
        publisher = ValidatedMarketPublisher(
            producer=producer,
            max_retries=3,
            retry_backoff_seconds=0.0,
        )
        summary = publisher.publish_bundle(bundle)

        assert summary.failures == 0
        assert summary.retries >= 2
        assert summary.raw_published == 4
        assert summary.validated_published == 4

    def test_publish_bundle_is_idempotent_for_same_payload(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorOK(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index("NIFTY50", "NSE:NIFTY50-INDEX", now=_now())
        producer = InMemoryProducer()
        publisher = ValidatedMarketPublisher(producer=producer, retry_backoff_seconds=0.0)

        first = publisher.publish_bundle(bundle)
        second = publisher.publish_bundle(bundle)

        assert first.raw_published == 4
        assert first.validated_published == 4
        assert second.raw_published == 0
        assert second.validated_published == 0
        assert second.dedup_skipped >= 8
