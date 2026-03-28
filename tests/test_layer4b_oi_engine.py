"""
Layer 4b tests — OI & derivatives feature engine.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.processors import (
    OIEngineConfig,
    OIFeatureEngine,
    OIFeaturePublisher,
    OIStreamProcessor,
)


def _ts(minute: int) -> str:
    return datetime(2026, 3, 28, 9, minute, tzinfo=timezone.utc).isoformat()


def _snapshot(minute: int, price_shift: float = 0.0, oi_shift: int = 0) -> dict:
    return {
        "timestamp": _ts(minute),
        "index": "NIFTY50",
        "expiry": "2026-04-02",
        "underlying_ltp": 22500.0,
        "contracts": [
            {"strike": 22400, "side": "CE", "ltp": 160 + price_shift, "volume": 1200, "oi": 2000 + oi_shift, "oi_change": 200, "iv": 0.22},
            {"strike": 22500, "side": "CE", "ltp": 120 + price_shift, "volume": 2000, "oi": 3200 + oi_shift, "oi_change": 300, "iv": 0.20},
            {"strike": 22600, "side": "CE", "ltp": 90 + price_shift, "volume": 900, "oi": 1600 + oi_shift, "oi_change": 150, "iv": 0.19},
            {"strike": 22400, "side": "PE", "ltp": 80 - price_shift, "volume": 800, "oi": 1700 + oi_shift, "oi_change": 100, "iv": 0.21},
            {"strike": 22500, "side": "PE", "ltp": 110 - price_shift, "volume": 1500, "oi": 2800 + oi_shift, "oi_change": 250, "iv": 0.23},
            {"strike": 22600, "side": "PE", "ltp": 150 - price_shift, "volume": 1100, "oi": 2100 + oi_shift, "oi_change": 180, "iv": 0.24},
            {"strike": 22700, "side": "CE", "ltp": 70 + price_shift, "volume": 600, "oi": 1300 + oi_shift, "oi_change": 90, "iv": 0.18},
            {"strike": 22700, "side": "PE", "ltp": 170 - price_shift, "volume": 700, "oi": 1400 + oi_shift, "oi_change": 120, "iv": 0.26},
        ],
    }


class TestOIEngine:
    def test_core_metrics_pcr_max_pain_and_greeks(self):
        engine = OIFeatureEngine(OIEngineConfig(min_strikes_for_compute=4, warmup_intervals=1))
        frame = engine.process_option_chain_snapshot(_snapshot(30))
        assert frame is not None
        assert frame.pcr_oi is not None and frame.pcr_oi > 0
        assert frame.pcr_volume is not None and frame.pcr_volume > 0
        assert frame.max_pain_strike in {22400, 22500, 22600, 22700}
        assert frame.gamma_exposure != 0
        assert frame.theta_pressure > 0
        assert frame.quality_flags.warmup is False

    def test_deduplicates_same_interval_snapshot(self):
        engine = OIFeatureEngine(OIEngineConfig(min_strikes_for_compute=4, warmup_intervals=1))
        first = engine.process_option_chain_snapshot(_snapshot(30))
        second = engine.process_option_chain_snapshot(_snapshot(30))
        assert first is not None
        assert second is None

    def test_buildup_signals_after_state_progression(self):
        engine = OIFeatureEngine(OIEngineConfig(min_strikes_for_compute=4, warmup_intervals=1))
        assert engine.process_option_chain_snapshot(_snapshot(30)) is not None
        frame = engine.process_option_chain_snapshot(_snapshot(31, price_shift=5.0, oi_shift=150))
        assert frame is not None
        assert "LONG_BUILDUP" in frame.signals or "SHORT_COVERING" in frame.signals

    def test_partial_chain_and_missing_strikes_flags(self):
        engine = OIFeatureEngine(OIEngineConfig(min_strikes_for_compute=10, warmup_intervals=1))
        snap = _snapshot(30)
        # Remove one middle strike to create structural gap.
        snap["contracts"] = [c for c in snap["contracts"] if c["strike"] != 22500]
        frame = engine.process_option_chain_snapshot(snap)
        assert frame is not None
        assert frame.quality_flags.is_partial_chain is True
        assert frame.quality_flags.missing_strikes is True
        assert frame.quality_flags.warmup is True


class TestOIStreamAndPublisher:
    def test_stream_processor_uses_quote_sync_and_emits_frame(self):
        proc = OIStreamProcessor(OIEngineConfig(min_strikes_for_compute=4, warmup_intervals=1))
        proc.process_event(
            {
                "index": "NIFTY50",
                "stream": "quote",
                "collected_at": _ts(29),
                "payload": {"symbol": "NSE:NIFTY50-INDEX", "ltp": 22510.0, "timestamp": _ts(29)},
            }
        )
        frame = proc.process_event(
            {
                "index": "NIFTY50",
                "stream": "option_chain",
                "collected_at": _ts(30),
                "payload": _snapshot(30),
            }
        )
        assert frame is not None
        assert frame.index == "NIFTY50"

    def test_oi_feature_publisher_topic_contract(self):
        engine = OIFeatureEngine(OIEngineConfig(min_strikes_for_compute=4, warmup_intervals=1))
        frame = engine.process_option_chain_snapshot(_snapshot(30))
        assert frame is not None
        producer = InMemoryProducer()
        pub = OIFeaturePublisher(producer)
        pub.publish(frame)
        assert len(producer.records) == 1
        rec = producer.records[0]
        assert rec.topic == "market.nifty50.oi_features"
        assert "NIFTY50:2026-04-02" in rec.key
        assert rec.value["quality_flags"]["warmup"] in {True, False}
