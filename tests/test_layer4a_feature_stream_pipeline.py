"""
Layer 4a stream processing tests from Kafka quote events to feature frames.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bdts.processors import Candle, FeatureStreamProcessor, IndicatorSpec


def _iso(minute: int, second: int = 0) -> str:
    return datetime(2026, 3, 28, 9, minute, second, tzinfo=timezone.utc).isoformat()


class _BackfillProvider:
    def fetch_1m(self, symbol: str, index: str, start: datetime, end: datetime) -> list[Candle]:
        candles: list[Candle] = []
        cursor = start
        while cursor <= end:
            end_ts = cursor.replace(second=59, microsecond=999000)
            candles.append(
                Candle(
                    symbol=symbol,
                    index=index,
                    resolution="1m",
                    start=cursor,
                    end=end_ts,
                    open=22500,
                    high=22501,
                    low=22499,
                    close=22500,
                    volume=100,
                    vwap=22500,
                    hh=22501,
                    ll=22499,
                    source="backfill",
                )
            )
            cursor = cursor + timedelta(minutes=1)
        return candles


def _quote_event(ts: str, ltp: float) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "quote",
        "collected_at": ts,
        "payload": {
            "symbol": "NSE:NIFTY50-INDEX",
            "ltp": ltp,
            "bid": ltp - 0.2,
            "ask": ltp + 0.2,
            "last_traded_qty": 10,
            "timestamp": ts,
        },
    }


class TestFeatureStreamPipeline:
    def test_stream_processor_emits_features_from_quote_events(self):
        proc = FeatureStreamProcessor(
            backfill_provider=_BackfillProvider(),
            indicators=[IndicatorSpec("EMA", 2), IndicatorSpec("VWAP")],
        )

        assert proc.process_market_event(_quote_event(_iso(30, 1), 22500.0)) == []
        out = proc.process_market_event(_quote_event(_iso(31, 1), 22501.0))
        assert len(out) == 1
        assert out[0].resolution == "1m"
        assert "ema_2" in out[0].indicators

    def test_stream_processor_handles_gap_with_backfill_features(self):
        proc = FeatureStreamProcessor(
            backfill_provider=_BackfillProvider(),
            indicators=[IndicatorSpec("EMA", 2)],
        )
        assert proc.process_market_event(_quote_event(_iso(30, 1), 22500.0)) == []
        out = proc.process_market_event(_quote_event(_iso(36, 1), 22506.0))
        # 30 live + five backfills (31..35) => feature outputs should be emitted.
        assert len(out) >= 5
        assert any(f.source in {"backfill", "synthetic_backfill"} for f in out)
