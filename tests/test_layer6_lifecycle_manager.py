"""
Layer 6 tests — lifecycle states, risk gating, conflicts, and publisher routing.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.lifecycle import LifecyclePublisher, StrategyLifecycleManager, default_layer6_config


def _iso(minute: int) -> str:
    return datetime(2026, 3, 28, 9, minute, tzinfo=timezone.utc).isoformat()


def _raw_signal(minute: int, signal_type: str = "BUY", confidence: float = 0.7) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "signal_raw",
        "collected_at": _iso(minute),
        "payload": {
            "timestamp": _iso(minute),
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "config_version": "layer5.v2",
            "symbol": "NIFTY28MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": signal_type,
            "confidence_score": confidence,
            "trace": {"inputs": {}, "rules_triggered": [], "scores": {}, "final_confidence": confidence},
            "tags": ["GAMMA_BREAKOUT"],
        },
    }


def _risk_event(minute: int, pcr: float = 1.0, gex: float = 1000.0, signals: list[str] | None = None) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "oi_feature",
        "collected_at": _iso(minute),
        "payload": {
            "timestamp": _iso(minute),
            "pcr_oi": pcr,
            "gamma_exposure": gex,
            "signals": signals or [],
        },
    }


class TestLifecycleRules:
    def test_disabled_state_blocks(self):
        cfg = default_layer6_config()
        cfg["states"] = [{"strategy_name": "derivatives_aware", "variant_id": "v1", "state": "DISABLED"}]
        mgr = StrategyLifecycleManager(cfg)
        out = mgr.process_event(_raw_signal(30))
        assert len(out) == 1
        assert out[0].decision == "BLOCK"
        assert out[0].reason == "state.disabled"

    def test_shadow_state_audit_only(self):
        cfg = default_layer6_config()
        cfg["states"] = [{"strategy_name": "derivatives_aware", "variant_id": "v1", "state": "SHADOW"}]
        mgr = StrategyLifecycleManager(cfg)
        out = mgr.process_event(_raw_signal(30))
        assert len(out) == 1
        assert out[0].decision == "SHADOW"
        assert out[0].reason == "state.shadow"

    def test_rate_limit_and_max_active(self):
        cfg = default_layer6_config()
        cfg["limits"]["rate_limit_per_minute"] = 1
        cfg["limits"]["max_active_signals"] = 1
        mgr = StrategyLifecycleManager(cfg)
        first = mgr.process_event(_raw_signal(30))
        second = mgr.process_event(_raw_signal(30, confidence=0.9))
        third = mgr.process_event(_raw_signal(31, confidence=0.95))
        assert first[0].decision == "ALLOW"
        assert second[0].decision == "BLOCK"
        assert second[0].reason == "limit.rate_per_minute"
        assert third[0].decision == "BLOCK"
        assert third[0].reason == "limit.max_active_signals"

    def test_dynamic_risk_gating_blocks_extreme_pcr(self):
        cfg = default_layer6_config()
        cfg["dynamic_risk_gating"]["enabled"] = True
        cfg["dynamic_risk_gating"]["pcr_extreme_high"] = 1.5
        mgr = StrategyLifecycleManager(cfg)
        mgr.process_event(_risk_event(30, pcr=1.8))
        out = mgr.process_event(_raw_signal(30))
        assert out[0].decision == "BLOCK"
        assert out[0].reason == "risk.pcr_extreme_high"

    def test_conflict_suppresses_lower_confidence(self):
        cfg = default_layer6_config()
        cfg["suppress_lower_conflict"] = True
        mgr = StrategyLifecycleManager(cfg)
        allow = mgr.process_event(_raw_signal(30, signal_type="BUY", confidence=0.9))
        block = mgr.process_event(_raw_signal(30, signal_type="SELL", confidence=0.6))
        assert allow[0].decision == "ALLOW"
        assert block[0].decision == "BLOCK"
        assert block[0].reason == "conflict.lower_confidence_suppressed"

    def test_reload_config_runtime(self):
        mgr = StrategyLifecycleManager(default_layer6_config())
        out1 = mgr.process_event(_raw_signal(30))
        assert out1[0].decision == "ALLOW"
        cfg = default_layer6_config()
        cfg["states"] = [{"strategy_name": "derivatives_aware", "variant_id": "v1", "state": "PAUSED"}]
        cfg["config_version"] = "layer6.v2"
        mgr.reload_config(cfg)
        out2 = mgr.process_event(_raw_signal(31))
        assert out2[0].decision == "BLOCK"
        assert out2[0].reason == "state.paused"
        assert out2[0].audit_event["config_version"] == "layer6.v2"


class TestLifecyclePublisher:
    def test_publisher_routes_validated_and_audit_topics(self):
        mgr = StrategyLifecycleManager(default_layer6_config())
        decision = mgr.process_event(_raw_signal(30))[0]
        producer = InMemoryProducer()
        pub = LifecyclePublisher(producer)
        pub.publish_decision(decision)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.signals.audit" in topics
        assert "market.nifty50.signals.validated" in topics

    def test_shadow_only_goes_to_audit(self):
        cfg = default_layer6_config()
        cfg["states"] = [{"strategy_name": "derivatives_aware", "variant_id": "v1", "state": "SHADOW"}]
        mgr = StrategyLifecycleManager(cfg)
        decision = mgr.process_event(_raw_signal(30))[0]
        producer = InMemoryProducer()
        pub = LifecyclePublisher(producer)
        pub.publish_decision(decision)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.signals.audit" in topics
        assert "market.nifty50.signals.validated" not in topics

