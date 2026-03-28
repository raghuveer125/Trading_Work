"""
Layer 3 consumer-side contract tests for downstream processors.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.ingestion import IngestionPipeline
from bdts.kafka import (
    InMemoryProducer,
    ValidatedMarketPublisher,
    validate_market_event,
    validate_rejected_event,
)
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


class TestLayer3ConsumerContracts:
    def test_all_published_market_events_satisfy_contract(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorOK(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index("NIFTY50", "NSE:NIFTY50-INDEX", now=_now())
        producer = InMemoryProducer()
        publisher = ValidatedMarketPublisher(producer=producer)
        publisher.publish_bundle(bundle)

        market_events = [r.value for r in producer.records if r.topic.startswith("market.") and r.topic != "market.rejected"]
        assert market_events
        for event in market_events:
            violations = validate_market_event(event)
            assert violations == []

    def test_rejected_events_satisfy_contract(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorRejectsQuote(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index("NIFTY50", "NSE:NIFTY50-INDEX", now=_now())
        producer = InMemoryProducer()
        publisher = ValidatedMarketPublisher(producer=producer)
        publisher.publish_bundle(bundle)

        rejected_events = [r.value for r in producer.records if r.topic == "market.rejected"]
        assert len(rejected_events) == 1
        violations = validate_rejected_event(rejected_events[0])
        assert violations == []

    def test_contract_validator_detects_broken_event(self):
        broken = {"index": "NIFTY50", "stream": "quote", "payload": {"symbol": "NSE:NIFTY50-INDEX"}}
        violations = validate_market_event(broken)
        codes = {v.code for v in violations}
        assert "contract.missing_field" in codes
