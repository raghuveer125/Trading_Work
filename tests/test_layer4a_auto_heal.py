"""
Layer 4a auto-healing tests: recover missing candles after connection gaps.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bdts.processors import AutoHealingCandleProcessor, Candle, CandleBuilder, Tick


def _ts(minute: int, second: int = 0) -> datetime:
    return datetime(2026, 3, 28, 9, minute, second, tzinfo=timezone.utc)


class _BackfillProvider:
    def __init__(self, candles: list[Candle]) -> None:
        self._candles = candles
        self.calls: list[tuple[datetime, datetime]] = []

    def fetch_1m(self, symbol: str, index: str, start: datetime, end: datetime) -> list[Candle]:
        self.calls.append((start, end))
        return [c for c in self._candles if start <= c.start <= end]


def _mk_backfill(minute: int, close: float) -> Candle:
    start = _ts(minute)
    end = start.replace(second=59, microsecond=999000)
    return Candle(
        symbol="NSE:NIFTY50-INDEX",
        index="NIFTY50",
        resolution="1m",
        start=start,
        end=end,
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=100,
        vwap=close,
        hh=close + 1,
        ll=close - 1,
    )


class TestAutoHealing:
    def test_auto_heals_5_minute_gap_with_backfill(self):
        provider = _BackfillProvider(
            candles=[_mk_backfill(m, 22500 + m) for m in [31, 32, 33, 34, 35]]
        )
        proc = AutoHealingCandleProcessor(builder=CandleBuilder(), backfill_provider=provider)

        # live minute 09:30
        assert proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22500, 10, _ts(30, 1))) == []
        assert proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22502, 15, _ts(30, 40))) == []

        # reconnect at 09:36 => should emit 09:30 live + 09:31..09:35 backfill
        emitted = proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22520, 12, _ts(36, 3)))
        assert len(emitted) == 6
        assert emitted[0].start == _ts(30)
        assert emitted[0].source == "live"
        for c in emitted[1:]:
            assert c.source == "backfill"

        flushed = proc.flush()
        assert len(flushed) == 1
        assert flushed[0].start == _ts(36)

    def test_partial_backfill_uses_synthetic_fill(self):
        provider = _BackfillProvider(candles=[_mk_backfill(31, 22531), _mk_backfill(33, 22533)])
        proc = AutoHealingCandleProcessor(builder=CandleBuilder(), backfill_provider=provider)

        assert proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22500, 10, _ts(30, 5))) == []
        emitted = proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22540, 10, _ts(34, 1)))

        # 09:30 live + 09:31(backfill) + 09:32(synthetic) + 09:33(backfill)
        assert len(emitted) == 4
        assert emitted[0].source == "live"
        assert emitted[1].source == "backfill"
        assert emitted[2].source == "synthetic_backfill"
        assert emitted[3].source == "backfill"

    def test_no_gap_no_backfill_call(self):
        provider = _BackfillProvider(candles=[])
        proc = AutoHealingCandleProcessor(builder=CandleBuilder(), backfill_provider=provider)

        proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22500, 10, _ts(30, 1)))
        emitted = proc.ingest_tick(Tick("NSE:NIFTY50-INDEX", "NIFTY50", 22510, 8, _ts(31, 1)))
        assert len(emitted) == 1
        assert emitted[0].start == _ts(30)
        assert provider.calls == []
