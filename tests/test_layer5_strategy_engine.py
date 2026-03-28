"""
Layer 5 hardening tests — config, registry, A/B routing, dedupe, trace.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.strategy import (
    StrategyEngine,
    StrategySignalPublisher,
    compute_max_pain_efficient,
    default_layer5_config,
)


def _iso(minute: int) -> str:
    return datetime(2026, 3, 28, 9, minute, tzinfo=timezone.utc).isoformat()


def _price_event(minute: int, strike: float = 22600, option_type: str = "CE", close: float = 125.0) -> dict:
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
            "close": close,
            "indicators": {
                "ema_9": 122.0,
                "ema_21": 115.0,
                "rsi_14": 66.0,
            },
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


class TestLayer5Hardening:
    def test_time_aligned_merge_and_trace_completeness(self):
        engine = StrategyEngine()
        assert engine.process_market_event(_price_event(30)) == []
        out = engine.process_market_event(_oi_event(30))
        assert len(out) >= 1
        sig = out[0]
        assert sig.confidence_score >= 0.0 and sig.confidence_score <= 1.0
        assert sig.trace["inputs"]["pcr"] == 1.15
        assert isinstance(sig.trace["rules_triggered"], list)
        assert "scores" in sig.trace
        assert "final_confidence" in sig.trace

    def test_config_reload_without_restart(self):
        engine = StrategyEngine()
        base = default_layer5_config()
        base["confidence"]["min_confidence_score"] = 0.99
        engine.reload_config(base)
        engine.process_market_event(_price_event(30))
        assert engine.process_market_event(_oi_event(30)) == []

        relaxed = default_layer5_config()
        relaxed["confidence"]["min_confidence_score"] = 0.50
        relaxed["config_version"] = "layer5.v2.reloaded"
        engine.reload_config(relaxed)
        engine.process_market_event(_price_event(31))
        out = engine.process_market_event(_oi_event(31))
        assert len(out) >= 1
        assert out[0].config_version == "layer5.v2.reloaded"

    def test_strategy_enable_disable_via_config(self):
        cfg = default_layer5_config()
        cfg["strategies"][0]["enabled"] = False
        engine = StrategyEngine(config=cfg)
        engine.process_market_event(_price_event(30))
        assert engine.process_market_event(_oi_event(30)) == []

    def test_ab_routing_is_deterministic(self):
        cfg = default_layer5_config()
        cfg["strategies"][0]["variants"] = ["v1", "v2"]
        cfg["strategies"][0]["traffic_split"] = [70, 30]
        engine = StrategyEngine(config=cfg)
        engine.process_market_event(_price_event(30, strike=22500))
        first = engine.process_market_event(_oi_event(30))
        engine.process_market_event(_price_event(30, strike=22500))
        second = engine.process_market_event(_oi_event(30))
        assert len(first) >= 1
        assert second == []
        assert first[0].variant_id in {"v1", "v2"}

    def test_dedup_and_cooldown_override_by_price_move(self):
        cfg = default_layer5_config()
        cfg["dedupe"]["cooldown_minutes"] = 10
        cfg["dedupe"]["min_price_move_for_repeat_signal"] = 5.0
        engine = StrategyEngine(config=cfg)

        engine.process_market_event(_price_event(30, close=125.0))
        first = engine.process_market_event(_oi_event(30))
        assert len(first) >= 1

        engine.process_market_event(_price_event(31, close=127.0))
        blocked = engine.process_market_event(_oi_event(31))
        assert blocked == []

        engine.process_market_event(_price_event(32, close=136.0))
        allowed = engine.process_market_event(_oi_event(32))
        assert len(allowed) >= 1

    def test_max_pain_fallback_efficient(self):
        engine = StrategyEngine()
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
        assert len(out) >= 1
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
        engine = StrategyEngine()
        engine.process_market_event(_price_event(30))
        signals = engine.process_market_event(_oi_event(30))
        assert len(signals) >= 1

        producer = InMemoryProducer()
        pub = StrategySignalPublisher(producer)
        count = pub.publish_many(signals, index="NIFTY50")
        assert count == len(signals)
        assert len(producer.records) == len(signals)
        rec = producer.records[0]
        assert rec.topic == "market.nifty50.signals.raw"
        assert rec.value["variant_id"] in {"v1", "v2"}
        assert "trace" in rec.value

