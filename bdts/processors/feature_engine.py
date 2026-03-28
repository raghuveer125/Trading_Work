"""
Config-driven feature engine for Layer 4a.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from bdts.processors.candle import Candle
from bdts.processors.indicators import atr, ema, hh_ll, rsi


def _to_float_or_none(value: float | None) -> float | None:
    if value is None:
        return None
    # NaN-safe output contract.
    if value != value:  # NaN check without importing math
        return None
    return float(value)


@dataclass(frozen=True)
class IndicatorSpec:
    name: str
    period: int | None = None

    @property
    def key(self) -> str:
        if self.period is None:
            return self.name.lower()
        return f"{self.name.lower()}_{self.period}"


@dataclass(frozen=True)
class FeatureFrame:
    timestamp: datetime
    symbol: str
    index: str
    resolution: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    source: str
    indicators: dict[str, float | None]
    warmup_flags: dict[str, bool]
    config_version: str


def _sma(values: list[float], period: int) -> float:
    if period < 1:
        raise ValueError("period must be >= 1")
    if len(values) < period:
        raise ValueError("not enough values for SMA")
    window = values[-period:]
    return sum(window) / period


class IndicatorRegistry:
    def __init__(self) -> None:
        self._handlers: dict[str, Callable[[list[Candle], int | None], float]] = {
            "EMA": self._calc_ema,
            "SMA": self._calc_sma,
            "RSI": self._calc_rsi,
            "ATR": self._calc_atr,
            "VWAP": self._calc_vwap,
            "HH": self._calc_hh,
            "LL": self._calc_ll,
        }

    def compute(self, spec: IndicatorSpec, candles: list[Candle]) -> float:
        name = spec.name.upper()
        if name not in self._handlers:
            raise ValueError(f"unsupported indicator '{name}'")
        return self._handlers[name](candles, spec.period)

    def required_len(self, spec: IndicatorSpec) -> int:
        name = spec.name.upper()
        period = spec.period or 1
        if name in {"EMA", "SMA", "HH", "LL"}:
            return period
        if name in {"RSI", "ATR"}:
            return period + 1
        if name == "VWAP":
            return 1
        raise ValueError(f"unsupported indicator '{name}'")

    def _calc_ema(self, candles: list[Candle], period: int | None) -> float:
        p = period or 9
        closes = [c.close for c in candles]
        return ema(closes[-max(p, len(closes)) :], p)

    def _calc_sma(self, candles: list[Candle], period: int | None) -> float:
        p = period or 20
        closes = [c.close for c in candles]
        return _sma(closes, p)

    def _calc_rsi(self, candles: list[Candle], period: int | None) -> float:
        p = period or 14
        closes = [c.close for c in candles]
        return rsi(closes, p)

    def _calc_atr(self, candles: list[Candle], period: int | None) -> float:
        p = period or 14
        return atr(candles, p)

    def _calc_vwap(self, candles: list[Candle], period: int | None) -> float:
        _ = period
        total_volume = sum(max(0, c.volume) for c in candles)
        if total_volume <= 0:
            return candles[-1].close
        total_pv = sum(c.close * max(0, c.volume) for c in candles)
        return total_pv / total_volume

    def _calc_hh(self, candles: list[Candle], period: int | None) -> float:
        p = period or 20
        hh, _ll = hh_ll(candles, p)
        return hh

    def _calc_ll(self, candles: list[Candle], period: int | None) -> float:
        p = period or 20
        _hh, ll = hh_ll(candles, p)
        return ll


class RollingFeatureEngine:
    """
    Rolling feature engine with:
    - warmup-safe indicator output
    - 5m rollup from 1m candles
    - config version tagging
    """

    def __init__(
        self,
        indicators: list[IndicatorSpec],
        config_version: str = "v1",
        max_history: int = 400,
    ) -> None:
        self._registry = IndicatorRegistry()
        self._indicators = indicators
        self._config_version = config_version
        self._max_history = max(50, max_history)
        self._history_1m: dict[str, list[Candle]] = {}
        self._bucket_5m: dict[str, tuple[datetime, list[Candle]]] = {}

    def on_candle_1m(self, candle: Candle) -> list[FeatureFrame]:
        key = self._symbol_key(candle.symbol, candle.index)
        history = self._history_1m.setdefault(key, [])
        history.append(candle)
        if len(history) > self._max_history:
            del history[: len(history) - self._max_history]

        out: list[FeatureFrame] = [self._build_feature_frame(candle, history)]

        rolled = self._on_rollup_5m(candle, key)
        if rolled is not None:
            out.append(self._build_feature_frame(rolled, self._history_1m[key]))

        return out

    def flush(self) -> list[FeatureFrame]:
        # End-of-stream flush for partially complete 5m buckets.
        return []

    def _on_rollup_5m(self, candle: Candle, key: str) -> Candle | None:
        bucket_start = candle.start.replace(minute=(candle.start.minute // 5) * 5, second=0, microsecond=0)
        state = self._bucket_5m.get(key)
        if state is None:
            self._bucket_5m[key] = (bucket_start, [candle])
            return None

        current_start, rows = state
        if bucket_start == current_start:
            rows.append(candle)
            self._bucket_5m[key] = (current_start, rows)
            return None

        rolled = self._aggregate_5m(rows) if len(rows) == 5 else None
        self._bucket_5m[key] = (bucket_start, [candle])
        return rolled

    def _aggregate_5m(self, rows: list[Candle]) -> Candle:
        rows = sorted(rows, key=lambda c: c.start)
        first = rows[0]
        last = rows[-1]
        total_volume = sum(c.volume for c in rows)
        vwap = (
            sum(c.close * max(0, c.volume) for c in rows) / total_volume
            if total_volume > 0
            else last.close
        )
        return Candle(
            symbol=first.symbol,
            index=first.index,
            resolution="5m",
            start=first.start,
            end=last.end,
            open=first.open,
            high=max(c.high for c in rows),
            low=min(c.low for c in rows),
            close=last.close,
            volume=total_volume,
            vwap=vwap,
            hh=max(c.high for c in rows),
            ll=min(c.low for c in rows),
            source=first.source,
        )

    def _build_feature_frame(self, candle: Candle, history_1m: list[Candle]) -> FeatureFrame:
        indicators: dict[str, float | None] = {}
        warmup: dict[str, bool] = {}
        # Indicators always computed from 1m history for deterministic baseline.
        for spec in self._indicators:
            key = spec.key
            required = self._registry.required_len(spec)
            if len(history_1m) < required:
                indicators[key] = None
                warmup[key] = True
                continue
            value = self._registry.compute(spec, history_1m)
            indicators[key] = _to_float_or_none(value)
            warmup[key] = indicators[key] is None

        return FeatureFrame(
            timestamp=candle.end,
            symbol=candle.symbol,
            index=candle.index,
            resolution=candle.resolution,
            open=candle.open,
            high=candle.high,
            low=candle.low,
            close=candle.close,
            volume=candle.volume,
            source=candle.source,
            indicators=indicators,
            warmup_flags=warmup,
            config_version=self._config_version,
        )

    @staticmethod
    def _symbol_key(symbol: str, index: str) -> str:
        return f"{index}:{symbol}"
