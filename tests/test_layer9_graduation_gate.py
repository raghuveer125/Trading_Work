"""
Layer 9 tests — graduation state machine and publisher.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.graduation import GraduationGate, GraduationPublisher, default_layer9_config
from bdts.kafka import InMemoryProducer


def _iso(day: int) -> str:
    return datetime(2026, 3, day, 10, 0, tzinfo=timezone.utc).isoformat()


def _perf_event(
    day: int,
    strategy: str = "derivatives_aware",
    variant: str = "v1",
    total_trades: int = 30,
    active_days: int = 10,
    win_rate: float = 0.55,
    drawdown: float = 0.20,
    slippage: float = 0.004,
    fill_rate: float = 0.97,
) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "performance_update",
        "payload": {
            "timestamp": _iso(day),
            "strategy_name": strategy,
            "variant_id": variant,
            "total_trades": total_trades,
            "active_days": active_days,
            "win_rate": win_rate,
            "drawdown": drawdown,
            "avg_slippage": slippage,
            "fill_rate": fill_rate,
        },
    }


def _shadow_event(strategy: str = "derivatives_aware", variant: str = "v1", passed: bool = True) -> dict:
    return {
        "stream": "shadow_report",
        "payload": {"strategy_name": strategy, "variant_id": variant, "passed": passed},
    }


class TestLayer9StateMachine:
    def test_requires_shadow_and_stability_before_live(self):
        gate = GraduationGate()
        # No shadow pass => keep paper.
        d1 = gate.process_event(_perf_event(1))[0]
        assert d1.new_state == "PAPER"
        assert d1.decision == "KEEP_PAPER"
        assert "SHADOW_NOT_PASSED" in d1.reasons

        gate.process_event(_shadow_event(passed=True))
        # First eligible window -> candidate.
        d2 = gate.process_event(_perf_event(2))[0]
        assert d2.new_state == "CANDIDATE"
        assert d2.decision == "KEEP_PAPER"
        # Second eligible window -> live.
        d3 = gate.process_event(_perf_event(3))[0]
        assert d3.new_state == "LIVE"
        assert d3.decision == "ALLOW_LIVE"
        assert "PROMOTION_APPROVED" in d3.reasons

    def test_live_regression_rollback_and_suspend(self):
        gate = GraduationGate()
        gate.process_event(_shadow_event(passed=True))
        gate.process_event(_perf_event(1))
        gate.process_event(_perf_event(2))
        live_ok = gate.process_event(_perf_event(3))[0]
        assert live_ok.new_state == "LIVE"

        # Soft regression => rollback to paper.
        rollback = gate.process_event(_perf_event(4, win_rate=0.30, drawdown=0.31))[0]
        assert rollback.decision == "ROLLBACK_TO_PAPER"
        assert rollback.new_state == "PAPER"

        # Re-promote quickly with good metrics.
        gate.process_event(_perf_event(5, win_rate=0.60, drawdown=0.10))
        gate.process_event(_perf_event(6, win_rate=0.60, drawdown=0.10))
        gate.process_event(_perf_event(7, win_rate=0.60, drawdown=0.10))
        # Hard regression => suspend.
        suspend = gate.process_event(_perf_event(8, win_rate=0.20, drawdown=0.45))[0]
        assert suspend.decision == "SUSPEND"
        assert suspend.new_state == "SUSPENDED"

    def test_per_strategy_variant_tracking_is_independent(self):
        gate = GraduationGate()
        gate.process_event(_shadow_event(strategy="derivatives_aware", variant="v1", passed=True))
        gate.process_event(_shadow_event(strategy="derivatives_aware", variant="v2", passed=False))

        v1_a = gate.process_event(_perf_event(1, variant="v1"))[0]
        v1_b = gate.process_event(_perf_event(2, variant="v1"))[0]
        v2 = gate.process_event(_perf_event(2, variant="v2"))[0]

        assert v1_a.new_state in {"CANDIDATE", "PAPER"}
        assert v1_b.new_state in {"LIVE", "CANDIDATE"}
        assert v2.new_state == "PAPER"
        assert "SHADOW_NOT_PASSED" in v2.reasons

    def test_runtime_config_reload_changes_behavior(self):
        gate = GraduationGate()
        gate.process_event(_shadow_event(passed=True))
        d1 = gate.process_event(_perf_event(1))[0]
        assert d1.decision == "KEEP_PAPER"

        cfg = default_layer9_config()
        cfg["config_version"] = "layer9.v2"
        cfg["promotion"]["stability_windows_required"] = 1
        gate.reload_config(cfg)
        d2 = gate.process_event(_perf_event(2))[0]
        assert d2.decision == "ALLOW_LIVE"
        assert d2.lifecycle_event["config_version"] == "layer9.v2"


class TestLayer9Publisher:
    def test_publisher_contract_topics(self):
        gate = GraduationGate()
        gate.process_event(_shadow_event(passed=True))
        decision = gate.process_event(_perf_event(1))[0]
        producer = InMemoryProducer()
        pub = GraduationPublisher(producer)
        pub.publish_decision(decision)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.strategy.lifecycle" in topics
        assert "market.nifty50.strategy.audit" in topics

