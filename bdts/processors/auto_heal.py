"""
Auto-healing stream processor for Layer 4a candle continuity.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Protocol

from bdts.processors.candle import Candle, CandleBuilder, Tick


def _minute_start(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.replace(second=0, microsecond=0)


class CandleBackfillProvider(Protocol):
    def fetch_1m(
        self,
        symbol: str,
        index: str,
        start: datetime,
        end: datetime,
    ) -> list[Candle]: ...


@dataclass
class AutoHealingCandleProcessor:
    """
    Builds live 1m candles and auto-recovers missing windows via backfill.
    """

    builder: CandleBuilder
    backfill_provider: CandleBackfillProvider

    def __post_init__(self) -> None:
        self._bucket_start: datetime | None = None
        self._bucket_ticks: list[Tick] = []
        self._last_emitted_start: datetime | None = None
        self._last_close: float | None = None
        self._last_symbol: str = ""
        self._last_index: str = ""

    def ingest_tick(self, tick: Tick) -> list[Candle]:
        minute = _minute_start(tick.timestamp)

        if self._bucket_start is None:
            self._bucket_start = minute
            self._bucket_ticks = [tick]
            return []

        if minute < self._bucket_start:
            # Drop out-of-order historical tick from already closed minute.
            return []

        if minute == self._bucket_start:
            self._bucket_ticks.append(tick)
            return []

        emitted: list[Candle] = []
        live_candle = self._flush_bucket()
        emitted.append(live_candle)

        missing = self._recover_missing_until(minute, tick.symbol, tick.index)
        emitted.extend(missing)

        self._bucket_start = minute
        self._bucket_ticks = [tick]
        return emitted

    def flush(self) -> list[Candle]:
        if not self._bucket_ticks:
            return []
        return [self._flush_bucket()]

    def _flush_bucket(self) -> Candle:
        candle = self.builder.build_1m(self._bucket_ticks)
        self._last_emitted_start = candle.start
        self._last_close = candle.close
        self._last_symbol = candle.symbol
        self._last_index = candle.index
        self._bucket_ticks = []
        return candle

    def _recover_missing_until(self, next_live_minute: datetime, symbol: str, index: str) -> list[Candle]:
        if self._last_emitted_start is None:
            return []

        expected = self._last_emitted_start + timedelta(minutes=1)
        if expected >= next_live_minute:
            return []

        backfilled = self.backfill_provider.fetch_1m(
            symbol=symbol,
            index=index,
            start=expected,
            end=next_live_minute - timedelta(minutes=1),
        )
        by_start = {_minute_start(c.start): c for c in backfilled}

        recovered: list[Candle] = []
        cursor = expected
        while cursor < next_live_minute:
            candle = by_start.get(cursor)
            if candle is None:
                candle = self._synth_candle(
                    symbol=symbol,
                    index=index,
                    start=cursor,
                )
            else:
                candle = Candle(
                    symbol=candle.symbol,
                    index=candle.index,
                    resolution=candle.resolution,
                    start=candle.start,
                    end=candle.end,
                    open=candle.open,
                    high=candle.high,
                    low=candle.low,
                    close=candle.close,
                    volume=candle.volume,
                    vwap=candle.vwap,
                    hh=candle.hh,
                    ll=candle.ll,
                    source="backfill",
                )
            recovered.append(candle)
            self._last_emitted_start = candle.start
            self._last_close = candle.close
            self._last_symbol = candle.symbol
            self._last_index = candle.index
            cursor += timedelta(minutes=1)
        return recovered

    def _synth_candle(self, symbol: str, index: str, start: datetime) -> Candle:
        close = float(self._last_close or 0.0)
        end = start.replace(second=59, microsecond=999000)
        return Candle(
            symbol=symbol or self._last_symbol,
            index=index or self._last_index,
            resolution="1m",
            start=start,
            end=end,
            open=close,
            high=close,
            low=close,
            close=close,
            volume=0,
            vwap=close,
            hh=close,
            ll=close,
            source="synthetic_backfill",
        )
