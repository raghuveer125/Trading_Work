"""
Layer 8 tests — risk engine contract.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bdts.kafka import InMemoryProducer
from bdts.risk import RiskEngine, RiskPublisher, default_layer8_config


def _iso(minute: int, second: int = 0) -> str:
    return datetime(2026, 3, 28, 9, minute, second, tzinfo=timezone.utc).isoformat()


def _fresh_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _sized_signal(ts: str | None = None, confidence: float = 0.8, capital: float = 50000.0, signal_type: str = "BUY") -> dict:
    timestamp = ts or _fresh_now_iso()
    return {
        "index": "NIFTY50",
        "stream": "signal_sized",
        "collected_at": timestamp,
        "payload": {
            "timestamp": timestamp,
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "symbol": "NIFTY28MAR2622600CE",
            "strike": 22600.0,
            "expiry": "2026-04-02",
            "option_type": "CE",
            "signal_type": signal_type,
            "confidence_score": confidence,
            "capital": {"allocated_inr": capital},
            "trace": {"inputs": {}, "rules_triggered": [], "scores": {}, "final_confidence": confidence},
        },
    }


def _oi_risk(ts: str, pcr: float = 1.0, gex: float = 1000.0, signals: list[str] | None = None) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "oi_feature",
        "collected_at": ts,
        "payload": {
            "timestamp": ts,
            "pcr_oi": pcr,
            "gamma_exposure": gex,
            "signals": signals or [],
        },
    }


class TestLayer8RiskEngine:
    def test_passes_valid_signal(self):
        eng = RiskEngine()
        out = eng.process_event(_sized_signal())
        assert len(out) == 1
        assert out[0].decision == "PASS"
        assert out[0].approved_signal is not None
        assert out[0].approved_signal["risk_status"] == "APPROVED"

    def test_blocks_low_confidence_and_stale(self):
        eng = RiskEngine()
        stale_ts = (datetime.now(timezone.utc) - timedelta(minutes=10)).replace(microsecond=0).isoformat()
        out = eng.process_event(_sized_signal(ts=stale_ts, confidence=0.2))
        assert out[0].decision == "BLOCK"
        assert "LOW_CONFIDENCE" in out[0].reasons
        assert "STALE_SIGNAL" in out[0].reasons

    def test_replay_mode_does_not_mark_historical_signal_stale(self, monkeypatch):
        monkeypatch.setenv("RUN_MODE", "REPLAY")
        eng = RiskEngine()
        out = eng.process_event(_sized_signal(ts=_iso(16)))
        assert out[0].decision == "PASS"
        assert "STALE_SIGNAL" not in out[0].reasons

    def test_blocks_on_kill_switch_daily_loss(self):
        eng = RiskEngine()
        eng.process_event({"stream": "pnl_update", "payload": {"day_pnl_inr": -6000}})
        out = eng.process_event(_sized_signal())
        assert out[0].decision == "BLOCK"
        assert "KILL_SWITCH_ACTIVE" in out[0].reasons

    def test_strategy_level_cooldown(self):
        cfg = default_layer8_config()
        cfg["strategy"]["cooldown_seconds"] = 600
        eng = RiskEngine(cfg)
        first = eng.process_event(_sized_signal())
        second = eng.process_event(_sized_signal())
        assert first[0].decision == "PASS"
        assert second[0].decision == "BLOCK"
        assert "STRATEGY_COOLDOWN" in second[0].reasons

    def test_portfolio_and_index_exposure_limits(self):
        cfg = default_layer8_config()
        cfg["portfolio"]["total_capital_inr"] = 100000.0
        cfg["portfolio"]["max_total_exposure_pct"] = 0.5
        cfg["portfolio"]["max_index_exposure_pct"]["NIFTY50"] = 0.5
        cfg["signal"]["max_capital_per_trade_inr"] = 100000.0
        eng = RiskEngine(cfg)
        first = eng.process_event(_sized_signal(capital=50000.0))
        second = eng.process_event(_sized_signal(capital=10000.0))
        assert first[0].decision == "PASS"
        assert second[0].decision == "BLOCK"
        assert "TOTAL_EXPOSURE_LIMIT" in second[0].reasons or "INDEX_EXPOSURE_LIMIT" in second[0].reasons

    def test_overlap_and_volatility_guard(self):
        cfg = default_layer8_config()
        cfg["strategy"]["cooldown_seconds"] = 0
        cfg["overlap"]["max_positions_same_key"] = 1
        cfg["guards"]["volatility"]["pcr_extreme_high"] = 1.5
        eng = RiskEngine(cfg)
        first = eng.process_event(_sized_signal())
        assert first[0].decision == "PASS"

        # Overlap block on same key
        overlap = eng.process_event(_sized_signal(signal_type="BUY"))
        assert overlap[0].decision == "BLOCK"
        assert "POSITION_OVERLAP" in overlap[0].reasons

        # Volatility block
        ts = _fresh_now_iso()
        eng.process_event(_oi_risk(ts=ts, pcr=1.9))
        vol = eng.process_event(_sized_signal(ts=ts, signal_type="SELL"))
        assert vol[0].decision == "BLOCK"
        assert "PCR_EXTREME_HIGH" in vol[0].reasons


class TestLayer8Publisher:
    def test_publisher_contract_topics(self):
        eng = RiskEngine()
        pass_decision = eng.process_event(_sized_signal())[0]

        producer = InMemoryProducer()
        pub = RiskPublisher(producer)
        pub.publish_decision(pass_decision)
        pass_topics = [r.topic for r in producer.records]
        assert "market.nifty50.signals.risk_validated" in pass_topics
        assert "market.nifty50.signals.audit" in pass_topics

        producer.clear()
        block_decision = eng.process_event(_sized_signal(confidence=0.1))[0]
        pub.publish_decision(block_decision)
        block_topics = [r.topic for r in producer.records]
        assert "market.nifty50.risk.breach" in block_topics
        assert "market.nifty50.signals.audit" in block_topics
