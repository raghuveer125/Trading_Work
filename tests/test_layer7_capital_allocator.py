"""
Layer 7 tests — capital allocation engine and publisher.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.capital import CapitalAllocator, CapitalPublisher, default_layer7_config
from bdts.kafka import InMemoryProducer


def _iso(minute: int) -> str:
    return datetime(2026, 3, 28, 9, minute, tzinfo=timezone.utc).isoformat()


def _validated_signal(minute: int, confidence: float = 0.8, strategy: str = "derivatives_aware", index: str = "NIFTY50") -> dict:
    return {
        "index": index,
        "stream": "signal_validated",
        "collected_at": _iso(minute),
        "payload": {
            "timestamp": _iso(minute),
            "strategy_name": strategy,
            "variant_id": "v1",
            "symbol": "NIFTY28MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": "BUY",
            "confidence_score": confidence,
            "trace": {"inputs": {}, "rules_triggered": [], "scores": {}, "final_confidence": confidence},
        },
    }


class TestLayer7Allocator:
    def test_allocates_sized_signal_with_explainable_capital_block(self):
        alloc = CapitalAllocator()
        out = alloc.process_event(_validated_signal(30, confidence=0.9))
        assert len(out) == 1
        d = out[0]
        assert d.decision == "ALLOCATE"
        assert d.sized_signal is not None
        assert d.sized_signal["capital"]["allocated_inr"] > 0
        assert d.sized_signal["capital"]["config_version"].startswith("layer7.")

    def test_blocks_when_global_risk_state_halted(self):
        alloc = CapitalAllocator()
        alloc.process_event({"stream": "risk_state", "payload": {"state": "HALTED"}})
        out = alloc.process_event(_validated_signal(30))
        assert out[0].decision == "BLOCK"
        assert out[0].reason == "risk_state.halted"

    def test_per_strategy_cap_enforced(self):
        cfg = default_layer7_config()
        cfg["capital"]["total_capital_inr"] = 100000.0
        cfg["capital"]["per_signal_base_pct"] = 0.5
        cfg["capital"]["max_allocation_inr"] = 60000.0
        cfg["capital"]["max_total_exposure_pct"] = 1.0
        cfg["capital"]["per_index_max_pct"]["NIFTY50"] = 1.0
        cfg["capital"]["per_strategy_max_pct"]["derivatives_aware"] = 0.5
        alloc = CapitalAllocator(cfg)
        first = alloc.process_event(_validated_signal(30, confidence=1.0))[0]
        second = alloc.process_event(_validated_signal(31, confidence=1.0))[0]
        assert first.decision == "ALLOCATE"
        assert second.decision == "BLOCK"
        assert second.reason == "cap.strategy_exposure"

    def test_per_index_cap_enforced(self):
        cfg = default_layer7_config()
        cfg["capital"]["total_capital_inr"] = 100000.0
        cfg["capital"]["per_signal_base_pct"] = 0.5
        cfg["capital"]["max_allocation_inr"] = 60000.0
        cfg["capital"]["max_total_exposure_pct"] = 1.0
        cfg["capital"]["per_index_max_pct"]["NIFTY50"] = 0.5
        cfg["capital"]["per_strategy_max_pct"]["derivatives_aware"] = 1.0
        alloc = CapitalAllocator(cfg)
        first = alloc.process_event(_validated_signal(30, confidence=1.0))[0]
        second = alloc.process_event(_validated_signal(31, confidence=1.0))[0]
        assert first.decision == "ALLOCATE"
        assert second.decision == "BLOCK"
        assert second.reason == "cap.index_exposure"

    def test_performance_scaling_reduces_allocation_on_drawdown(self):
        cfg = default_layer7_config()
        alloc = CapitalAllocator(cfg)
        alloc.process_event(
            {
                "stream": "performance_update",
                "payload": {"strategy_name": "derivatives_aware", "drawdown_pct": 0.15, "consistency_score": 0.5},
            }
        )
        out = alloc.process_event(_validated_signal(30, confidence=1.0))[0]
        assert out.decision == "ALLOCATE"
        assert out.sized_signal is not None
        assert out.sized_signal["capital"]["performance_multiplier"] == cfg["performance_scaling"]["drawdown_multiplier"]

    def test_reload_config_runtime(self):
        alloc = CapitalAllocator()
        cfg = default_layer7_config()
        cfg["config_version"] = "layer7.v2"
        cfg["capital"]["per_signal_base_pct"] = 0.10
        alloc.reload_config(cfg)
        out = alloc.process_event(_validated_signal(30, confidence=1.0))[0]
        assert out.decision in {"ALLOCATE", "BLOCK"}
        if out.sized_signal is not None:
            assert out.sized_signal["capital"]["config_version"] == "layer7.v2"

    def test_release_exposure_allows_next_allocation(self):
        cfg = default_layer7_config()
        cfg["capital"]["total_capital_inr"] = 100000.0
        cfg["capital"]["per_signal_base_pct"] = 0.5
        cfg["capital"]["max_allocation_inr"] = 60000.0
        cfg["capital"]["max_total_exposure_pct"] = 0.5
        cfg["capital"]["per_index_max_pct"]["NIFTY50"] = 1.0
        cfg["capital"]["per_strategy_max_pct"]["derivatives_aware"] = 1.0
        alloc = CapitalAllocator(cfg)
        first = alloc.process_event(_validated_signal(30, confidence=1.0))[0]
        second = alloc.process_event(_validated_signal(31, confidence=1.0))[0]
        assert first.decision == "ALLOCATE"
        assert second.decision == "BLOCK"
        alloc.process_event(
            {
                "stream": "position_closed",
                "payload": {"strategy_name": "derivatives_aware", "index": "NIFTY50", "released_inr": 50000.0},
            }
        )
        third = alloc.process_event(_validated_signal(32, confidence=1.0))[0]
        assert third.decision == "ALLOCATE"


class TestLayer7Publisher:
    def test_publisher_routes_sized_and_audit_topics(self):
        alloc = CapitalAllocator()
        decision = alloc.process_event(_validated_signal(30, confidence=0.9))[0]
        producer = InMemoryProducer()
        pub = CapitalPublisher(producer)
        pub.publish_decision(decision)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.capital.audit" in topics
        if decision.decision == "ALLOCATE":
            assert "market.nifty50.signals.sized" in topics
