"""
Canonical Layer 4a: Candle Processor (OHLCV + indicators).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable


@dataclass(frozen=True)
class Tick:
    symbol: str
    index: str
    price: float
    volume: int
    timestamp: datetime


@dataclass(frozen=True)
class Candle:
    symbol: str
    index: str
    resolution: str
    start: datetime
    end: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float
    hh: float
    ll: float
    source: str = "live"


def _minute_start(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.replace(second=0, microsecond=0)


class CandleBuilder:
    """Builds 1-minute candles from ticks."""

    def build_1m(self, ticks: Iterable[Tick]) -> Candle:
        rows = sorted(ticks, key=lambda t: t.timestamp)
        if not rows:
            raise ValueError("cannot build candle from empty tick list")

        first = rows[0]
        start = _minute_start(first.timestamp)
        end = start.replace(second=59, microsecond=999000)

        prices = [t.price for t in rows]
        vols = [max(0, int(t.volume)) for t in rows]
        open_ = prices[0]
        high_ = max(prices)
        low_ = min(prices)
        close_ = prices[-1]
        total_vol = sum(vols)
        vwap = (
            sum(price * vol for price, vol in zip(prices, vols)) / total_vol
            if total_vol > 0
            else close_
        )

        return Candle(
            symbol=first.symbol,
            index=first.index,
            resolution="1m",
            start=start,
            end=end,
            open=open_,
            high=high_,
            low=low_,
            close=close_,
            volume=total_vol,
            vwap=vwap,
            hh=high_,
            ll=low_,
            source="live",
        )
