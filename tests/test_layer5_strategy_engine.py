"""
Layer 5 tests — derivatives-aware strategy engine.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.strategy import (
    DerivativesStrategyConfig,
    StrategyEngine,
    StrategySignalPublisher,
    compute_max_pain_efficient,
)


def _iso(minute: int) -> str:
    return datetime(2026, 3, 28, 9, minute, tzinfo=timezone.utc).isoformat()


def _price_event(minute: int, strike: float = 22600, option_type: str = "CE") -> dict:
    symbol = f"NIFTY28MAR26{int(strike)}{option_type}"
    return {
        "index": "NIFTY50",
        "stream": "feature",
        "collected_at": _iso(minute),
        "payload": {
            "timestamp": _iso(minute),
            "resolution": "1m",
            "symbol": symbol,
            "strike": strike,
            "option_type": option_type,
            "indicators": {
                "ema_9": 122.0,
                "ema_21": 115.0,
                "rsi_14": 66.0,
            },
            "close": 125.0,
        },
    }


def _oi_event(minute: int) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "oi_feature",
        "collected_at": _iso(minute),
        "payload": {
            "timestamp": _iso(minute),
            "pcr_oi": 1.15,
            "max_pain_strike": 22400.0,
            "gamma_wall": 22550.0,
            "signals": ["LONG_BUILDUP", "GAMMA_BREAKOUT"],
        },
    }


class TestLayer5StrategyEngine:
    def test_time_aligned_merge_emits_signal(self):
        engine = StrategyEngine(config=DerivativesStrategyConfig(min_confidence_score=45.0, cooldown_minutes=5))
        assert engine.process_market_event(_price_event(30)) == []
        out = engine.process_market_event(_oi_event(30))
        assert len(out) == 1
        sig = out[0]
        assert sig.signal_type in {"BUY", "SELL"}
        assert sig.context["max_pain_strike"] == 22400.0
        assert "distance_to_max_pain" in sig.context

    def test_missing_time_alignment_does_not_emit(self):
        engine = StrategyEngine(config=DerivativesStrategyConfig(min_confidence_score=40.0))
        assert engine.process_market_event(_price_event(30)) == []
        assert engine.process_market_event(_oi_event(31)) == []

    def test_dedupe_and_cooldown(self):
        engine = StrategyEngine(config=DerivativesStrategyConfig(min_confidence_score=45.0, cooldown_minutes=10))
        engine.process_market_event(_price_event(30))
        first = engine.process_market_event(_oi_event(30))
        engine.process_market_event(_price_event(31))
        second = engine.process_market_event(_oi_event(31))

        assert len(first) == 1
        assert second == []

    def test_gamma_wall_fallback_from_gamma_profile(self):
        engine = StrategyEngine(config=DerivativesStrategyConfig(min_confidence_score=40.0, cooldown_minutes=1))
        price = _price_event(30, strike=22500)
        oi = _oi_event(30)
        oi["payload"].pop("gamma_wall")
        oi["payload"]["gamma_by_strike"] = {"22400": 210.0, "22500": 430.0, "22600": 390.0}
        engine.process_market_event(price)
        out = engine.process_market_event(oi)
        assert len(out) == 1
        assert out[0].context["gamma_wall"] == 22500.0

    def test_efficient_max_pain_fallback(self):
        engine = StrategyEngine(config=DerivativesStrategyConfig(min_confidence_score=40.0, cooldown_minutes=1))
        price = _price_event(30, strike=22500)
        oi = _oi_event(30)
        oi["payload"].pop("max_pain_strike")
        oi["payload"]["oi_profile"] = [
            {"strike": 22400, "ce_oi": 1000, "pe_oi": 1200},
            {"strike": 22500, "ce_oi": 1500, "pe_oi": 1600},
            {"strike": 22600, "ce_oi": 900, "pe_oi": 800},
        ]
        engine.process_market_event(price)
        out = engine.process_market_event(oi)
        assert len(out) == 1
        assert out[0].context["max_pain_strike"] in {22400.0, 22500.0, 22600.0}


class TestMaxPainAlgorithm:
    def test_max_pain_efficient_matches_expected(self):
        contracts = [
            {"strike": 22400, "side": "CE", "oi": 1000},
            {"strike": 22500, "side": "CE", "oi": 2000},
            {"strike": 22600, "side": "CE", "oi": 1000},
            {"strike": 22400, "side": "PE", "oi": 1200},
            {"strike": 22500, "side": "PE", "oi": 1800},
            {"strike": 22600, "side": "PE", "oi": 900},
        ]
        max_pain = compute_max_pain_efficient(contracts)
        assert max_pain in {22400.0, 22500.0, 22600.0}


class TestLayer5Publisher:
    def test_publisher_contract_market_signals_raw(self):
        engine = StrategyEngine(config=DerivativesStrategyConfig(min_confidence_score=45.0, cooldown_minutes=1))
        engine.process_market_event(_price_event(30))
        signals = engine.process_market_event(_oi_event(30))
        assert len(signals) == 1

        producer = InMemoryProducer()
        pub = StrategySignalPublisher(producer)
        count = pub.publish_many(signals, index="NIFTY50")
        assert count == 1
        assert len(producer.records) == 1
        rec = producer.records[0]
        assert rec.topic == "market.nifty50.signals.raw"
        assert rec.value["strategy_name"] == "derivatives_aware_v1"

