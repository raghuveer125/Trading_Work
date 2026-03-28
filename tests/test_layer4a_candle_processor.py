"""
Canonical Layer 4a Tests — Candle Processor.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from bdts.processors import Candle, CandleBuilder, Tick, atr, ema, hh_ll, rsi


def _ts(second: int) -> datetime:
    return datetime(2026, 3, 28, 9, 30, second, tzinfo=timezone.utc)


class TestCandleBuilder:
    def test_build_1m_candle(self):
        ticks = [
            Tick(symbol="NSE:NIFTY50-INDEX", index="NIFTY50", price=22500.0, volume=10, timestamp=_ts(1)),
            Tick(symbol="NSE:NIFTY50-INDEX", index="NIFTY50", price=22502.0, volume=15, timestamp=_ts(10)),
            Tick(symbol="NSE:NIFTY50-INDEX", index="NIFTY50", price=22498.0, volume=8, timestamp=_ts(20)),
            Tick(symbol="NSE:NIFTY50-INDEX", index="NIFTY50", price=22501.0, volume=12, timestamp=_ts(40)),
        ]
        candle = CandleBuilder().build_1m(ticks)
        assert candle.open == 22500.0
        assert candle.high == 22502.0
        assert candle.low == 22498.0
        assert candle.close == 22501.0
        assert candle.volume == 45
        assert candle.vwap > 22499.0
        assert candle.hh == candle.high
        assert candle.ll == candle.low

    def test_build_1m_rejects_empty_ticks(self):
        with pytest.raises(ValueError):
            CandleBuilder().build_1m([])


class TestIndicators:
    def test_ema(self):
        value = ema([100, 102, 101, 103, 104], period=3)
        assert 102.0 < value < 104.5

    def test_rsi(self):
        closes = [100, 101, 102, 101, 103, 104, 105, 104, 106, 107, 108, 109, 110, 109, 111, 112]
        value = rsi(closes, period=14)
        assert 0.0 <= value <= 100.0

    def test_atr(self):
        candles = [
            Candle("S", "I", "1m", _ts(0), _ts(59), 100, 101, 99, 100, 10, 100, 101, 99),
            Candle("S", "I", "1m", _ts(0), _ts(59), 100, 102, 99, 101, 10, 101, 102, 99),
            Candle("S", "I", "1m", _ts(0), _ts(59), 101, 103, 100, 102, 10, 102, 103, 100),
            Candle("S", "I", "1m", _ts(0), _ts(59), 102, 104, 101, 103, 10, 103, 104, 101),
        ]
        value = atr(candles, period=3)
        assert value > 0

    def test_hh_ll(self):
        candles = [
            Candle("S", "I", "1m", _ts(0), _ts(59), 100, 101, 99, 100, 10, 100, 101, 99),
            Candle("S", "I", "1m", _ts(0), _ts(59), 100, 102, 98, 101, 10, 101, 102, 98),
            Candle("S", "I", "1m", _ts(0), _ts(59), 101, 103, 97, 102, 10, 102, 103, 97),
        ]
        hh, ll = hh_ll(candles, lookback=3)
        assert hh == 103
        assert ll == 97
