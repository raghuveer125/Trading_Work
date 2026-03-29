from __future__ import annotations

from datetime import UTC, datetime, timedelta

from bdts.kafka import InMemoryProducer
from bdts.runtime.pipeline_workers import (
    CandleRuntimeProcessor,
    StrategyRuntimeAdapter,
    TickValidationRuntime,
    normalize_tick_payload,
)


def test_normalize_tick_payload_accepts_iso_timestamp():
    payload = normalize_tick_payload(
        {
            "timestamp": "2026-03-29T09:15:00+00:00",
            "symbol": "NSE:NIFTY50-INDEX",
            "ltp": 22500.0,
            "last_traded_qty": 12,
            "bid": 22499.8,
            "ask": 22500.2,
        }
    )
    assert payload["symbol"] == "NSE:NIFTY50-INDEX"
    assert payload["volume"] == 12.0
    assert isinstance(payload["timestamp"], int)


def test_tick_validation_runtime_routes_valid_tick_to_validated_topic():
    producer = InMemoryProducer()
    runtime = TickValidationRuntime(producer)
    ok = runtime.handle(
        {
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "symbol": "NSE:NIFTY50-INDEX",
            "index": "NIFTY50",
            "ltp": 22500.0,
            "volume": 10,
            "bid": 22499.9,
            "ask": 22500.1,
            "source": "REPLAY",
        },
        now=datetime.now(UTC),
    )
    assert ok is True
    assert producer.records[0].topic == "market.validated.ticks"


def test_tick_validation_runtime_accepts_historical_tick_in_replay(monkeypatch):
    monkeypatch.setenv("RUN_MODE", "REPLAY")
    producer = InMemoryProducer()
    runtime = TickValidationRuntime(producer)
    ok = runtime.handle(
        {
            "timestamp": int(datetime(2026, 3, 27, 9, 15, tzinfo=UTC).timestamp() * 1000),
            "symbol": "NSE:NIFTY50-INDEX",
            "index": "NIFTY50",
            "ltp": 22500.0,
            "volume": 10,
            "bid": 22499.9,
            "ask": 22500.1,
            "source": "REPLAY",
        }
    )
    assert ok is True
    assert producer.records[0].topic == "market.validated.ticks"


def test_candle_runtime_processor_flushes_idle_bucket():
    processor = CandleRuntimeProcessor(flush_after_seconds=1.0)
    first = {
        "timestamp": int(datetime(2026, 3, 29, 9, 15, 0, tzinfo=UTC).timestamp() * 1000),
        "symbol": "NSE:NIFTY50-INDEX",
        "index": "NIFTY50",
        "ltp": 22500.0,
        "volume": 10,
        "bid": 22499.8,
        "ask": 22500.2,
        "source": "REPLAY",
    }
    second = dict(first)
    second["timestamp"] = int(datetime(2026, 3, 29, 9, 15, 20, tzinfo=UTC).timestamp() * 1000)
    second["ltp"] = 22502.0
    assert processor.ingest(first) == []
    assert processor.ingest(second) == []
    candles = processor.flush_idle(now=datetime(2026, 3, 29, 9, 15, 22, tzinfo=UTC) + timedelta(seconds=1))
    assert len(candles) == 1
    assert candles[0]["interval"] == "1m"
    assert candles[0]["close"] == 22502.0


def test_strategy_runtime_adapter_emits_signal_from_candle():
    adapter = StrategyRuntimeAdapter()
    signals = adapter.process_candle(
        {
            "timestamp": int(datetime(2026, 3, 29, 9, 16, 0, tzinfo=UTC).timestamp() * 1000),
            "symbol": "NSE:NIFTY50-INDEX",
            "index": "NIFTY50",
            "interval": "1m",
            "open": 22500.0,
            "high": 22510.0,
            "low": 22495.0,
            "close": 22508.0,
            "volume": 100,
            "source": "REPLAY",
        }
    )
    assert len(signals) >= 1
    assert signals[0].signal_type in {"BUY", "SELL"}
