"""
Layer 4a feature publisher contract tests.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.processors import FeatureFrame, FeaturePublisher


def _frame(resolution: str) -> FeatureFrame:
    return FeatureFrame(
        timestamp=datetime(2026, 3, 28, 9, 31, tzinfo=timezone.utc),
        symbol="NSE:NIFTY50-INDEX",
        index="NIFTY50",
        resolution=resolution,
        open=22500.0,
        high=22502.0,
        low=22499.0,
        close=22501.0,
        volume=120,
        source="live",
        indicators={"ema_9": 22500.5},
        warmup_flags={"ema_9": False},
        config_version="v1",
    )


class TestFeaturePublisher:
    def test_publish_single_feature(self):
        producer = InMemoryProducer()
        publisher = FeaturePublisher(producer)
        publisher.publish(_frame("1m"))
        assert len(producer.records) == 1
        rec = producer.records[0]
        assert rec.topic == "market.nifty50.features.1m"
        assert "NIFTY50:NSE:NIFTY50-INDEX:1m" in rec.key
        assert rec.value["indicators"]["ema_9"] == 22500.5

    def test_publish_many_features(self):
        producer = InMemoryProducer()
        publisher = FeaturePublisher(producer)
        count = publisher.publish_many([_frame("1m"), _frame("5m")])
        assert count == 2
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.features.1m" in topics
        assert "market.nifty50.features.5m" in topics
