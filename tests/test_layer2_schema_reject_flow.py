"""
Layer 2 strict schema + dead-letter routing tests.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.validation import SchemaValidationRouter, ValidationService


def _now() -> datetime:
    return datetime(2026, 3, 29, 10, 0, tzinfo=timezone.utc)


def _epoch_now_ms() -> int:
    return int(_now().timestamp() * 1000)


class TestLayer2SchemaRejectFlow:
    def test_valid_tick_routes_to_validated_topic(self):
        producer = InMemoryProducer()
        router = SchemaValidationRouter(
            producer=producer,
            validator=ValidationService(max_staleness_seconds=30),
        )
        report = router.route(
            payload_type="tick",
            payload={
                "timestamp": _epoch_now_ms(),
                "symbol": "NSE:RELIANCE-EQ",
                "ltp": 2912.0,
                "volume": 1200.0,
                "bid": 2911.9,
                "ask": 2912.2,
                "source": "fyers_connector",
            },
            source="fyers_connector",
            now=_now(),
        )

        assert report.passed is True
        assert len(producer.records) == 1
        assert producer.records[0].topic == "market.validated.ticks"

    def test_missing_field_routes_to_rejected_topic(self):
        producer = InMemoryProducer()
        router = SchemaValidationRouter(
            producer=producer,
            validator=ValidationService(max_staleness_seconds=30),
        )
        report = router.route(
            payload_type="tick",
            payload={
                "timestamp": _epoch_now_ms(),
                "symbol": "NSE:RELIANCE-EQ",
                "volume": 1000.0,
                "source": "fyers_connector",
            },
            source="fyers_connector",
            now=_now(),
        )

        assert report.passed is False
        assert report.primary_reason == "MISSING_FIELD"
        assert len(producer.records) == 1
        record = producer.records[0]
        assert record.topic == "market.rejected.ticks"
        assert record.value["error_code"] == "MISSING_FIELD"
        assert record.value["source"] == "fyers_connector"
        assert "original_payload" in record.value

    def test_invalid_value_routes_to_option_rejected_topic(self):
        producer = InMemoryProducer()
        router = SchemaValidationRouter(
            producer=producer,
            validator=ValidationService(max_staleness_seconds=30),
        )
        report = router.route(
            payload_type="option_chain",
            payload={
                "timestamp": _epoch_now_ms(),
                "index": "NIFTY",
                "expiry": "2026-04-02",
                "strike": 24500.0,
                "option_type": "CALL",
                "ltp": 122.5,
                "oi": 1000,
                "oi_change": 200,
                "volume": 1300,
            },
            source="fyers_connector",
            now=_now(),
        )

        assert report.passed is False
        assert report.primary_reason == "INVALID_VALUE"
        assert len(producer.records) == 1
        assert producer.records[0].topic == "market.rejected.options"
        assert producer.records[0].value["error_code"] == "INVALID_VALUE"

    def test_stale_candle_routes_to_rejected_topic(self):
        producer = InMemoryProducer()
        router = SchemaValidationRouter(
            producer=producer,
            validator=ValidationService(max_staleness_seconds=15),
        )
        stale_ms = int(datetime(2026, 3, 29, 9, 50, tzinfo=timezone.utc).timestamp() * 1000)
        report = router.route(
            payload_type="candle",
            payload={
                "timestamp": stale_ms,
                "symbol": "NSE:NIFTY50-INDEX",
                "interval": "1m",
                "open": 22490.0,
                "high": 22510.0,
                "low": 22480.0,
                "close": 22500.0,
                "volume": 4500.0,
                "source": "processor",
            },
            source="processor",
            now=_now(),
        )

        assert report.passed is False
        assert report.primary_reason == "STALE_DATA"
        assert len(producer.records) == 1
        assert producer.records[0].topic == "market.rejected.candles"
        assert producer.records[0].value["error_code"] == "STALE_DATA"
