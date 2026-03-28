"""
Layer 4a feature engine tests:
- config-driven indicators
- warmup-safe outputs
- 5m rollup generation
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.processors import Candle, IndicatorSpec, RollingFeatureEngine


def _candle(minute: int, close: float) -> Candle:
    start = datetime(2026, 3, 28, 9, minute, tzinfo=timezone.utc)
    end = start.replace(second=59, microsecond=999000)
    return Candle(
        symbol="NSE:NIFTY50-INDEX",
        index="NIFTY50",
        resolution="1m",
        start=start,
        end=end,
        open=close - 1,
        high=close + 1,
        low=close - 2,
        close=close,
        volume=100,
        vwap=close,
        hh=close + 1,
        ll=close - 2,
        source="live",
    )


class TestFeatureEngine:
    def test_warmup_flags_until_period_ready(self):
        engine = RollingFeatureEngine(
            indicators=[
                IndicatorSpec("EMA", 3),
                IndicatorSpec("SMA", 3),
                IndicatorSpec("RSI", 14),
            ],
            config_version="vtest",
        )
        features = engine.on_candle_1m(_candle(30, 100))
        f = features[0]
        assert f.indicators["ema_3"] is None
        assert f.warmup_flags["ema_3"] is True
        assert f.indicators["sma_3"] is None
        assert f.warmup_flags["sma_3"] is True

    def test_indicator_values_after_warmup(self):
        engine = RollingFeatureEngine(
            indicators=[IndicatorSpec("EMA", 3), IndicatorSpec("SMA", 3)],
            config_version="vtest",
        )
        out = []
        for minute, close in zip([30, 31, 32, 33], [100, 101, 102, 103]):
            out = engine.on_candle_1m(_candle(minute, close))
        f = out[0]
        assert f.indicators["ema_3"] is not None
        assert f.indicators["sma_3"] is not None
        assert f.warmup_flags["ema_3"] is False
        assert f.warmup_flags["sma_3"] is False

    def test_5m_rollup_emitted_on_next_bucket(self):
        engine = RollingFeatureEngine(
            indicators=[IndicatorSpec("EMA", 2), IndicatorSpec("VWAP")],
            config_version="vtest",
        )
        emitted = []
        for m in [30, 31, 32, 33, 34, 35]:
            emitted = engine.on_candle_1m(_candle(m, 100 + (m - 30)))

        # On minute 35, previous 5-minute bucket (30..34) should roll.
        assert any(frame.resolution == "5m" for frame in emitted)
        rolled = [f for f in emitted if f.resolution == "5m"][0]
        assert rolled.open == 99
        assert rolled.close == 104
