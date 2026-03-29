"""
Layer 18 tests — performance tracker contract.
"""
from __future__ import annotations

from bdts.kafka import InMemoryProducer
from bdts.performance import PerformancePublisher, PerformanceTrackerService


def _trade_event(
    *,
    ts: str,
    strategy: str = "derivatives_aware",
    variant: str = "v1",
    pnl: float = 0.0,
    slippage: float = 0.001,
    fill_rate: float = 0.99,
) -> dict:
    return {
        "stream": "trade_result",
        "payload": {
            "timestamp": ts,
            "strategy_name": strategy,
            "variant_id": variant,
            "realized_pnl": pnl,
            "slippage": slippage,
            "fill_rate": fill_rate,
            "trade_closed": True,
        },
    }


class TestLayer18PerformanceTracker:
    def test_tracks_daily_summary_per_strategy_variant(self):
        svc = PerformanceTrackerService({"degradation": {"min_trades_for_check": 2}})
        day = "2026-03-29"
        svc.process_event(_trade_event(ts=f"{day}T10:00:00+00:00", pnl=100.0))
        out = svc.process_event(_trade_event(ts=f"{day}T10:01:00+00:00", pnl=-50.0))
        summary = out["summary"]
        assert summary is not None
        assert summary["strategy_name"] == "derivatives_aware"
        assert summary["variant_id"] == "v1"
        assert summary["total_trades"] == 2
        assert summary["wins"] == 1
        assert summary["losses"] == 1
        assert summary["win_rate"] == 0.5
        assert summary["realized_pnl"] == 50.0

    def test_config_driven_degradation_detection_warning_and_critical(self):
        svc = PerformanceTrackerService(
            {
                "degradation": {
                    "min_trades_for_check": 2,
                    "max_drawdown_warning": 0.10,
                    "max_drawdown_critical": 0.20,
                    "min_win_rate_warning": 0.5,
                    "min_win_rate_critical": 0.4,
                    "max_slippage_warning": 0.005,
                    "max_slippage_critical": 0.01,
                    "min_fill_rate_warning": 0.95,
                    "min_fill_rate_critical": 0.90,
                }
            }
        )
        day = "2026-03-29"
        svc.process_event(_trade_event(ts=f"{day}T10:00:00+00:00", pnl=100.0, slippage=0.002, fill_rate=0.99))
        warn = svc.process_event(_trade_event(ts=f"{day}T10:01:00+00:00", pnl=-80.0, slippage=0.006, fill_rate=0.94))
        assert warn["summary"]["degradation_level"] in {"WARNING", "CRITICAL"}
        assert warn["alerts"]

        crit = svc.process_event(_trade_event(ts=f"{day}T10:02:00+00:00", pnl=-100.0, slippage=0.02, fill_rate=0.80))
        assert crit["summary"]["degradation_level"] == "CRITICAL"
        assert crit["alerts"]

    def test_dedup_and_deterministic_summary(self):
        svc = PerformanceTrackerService({"degradation": {"min_trades_for_check": 1}})
        event = _trade_event(ts="2026-03-29T10:00:00+00:00", pnl=50.0)
        first = svc.process_event(event)
        second = svc.process_event(event)
        assert first["accepted"] is True
        assert second["accepted"] is False
        assert second["alerts"] == []
        assert first["summary"] == second["summary"]

    def test_publisher_contract(self):
        producer = InMemoryProducer()
        publisher = PerformancePublisher(producer)
        summary = {
            "trading_day": "2026-03-29",
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "degradation_level": "WARNING",
        }
        alerts = [
            {
                "trading_day": "2026-03-29",
                "strategy_name": "derivatives_aware",
                "variant_id": "v1",
                "severity": "WARNING",
            }
        ]
        publisher.publish_summary(summary)
        publisher.publish_alerts(alerts)

        topics = [r.topic for r in producer.records]
        assert "system.performance.summary" in topics
        assert "system.performance.degradation" in topics
