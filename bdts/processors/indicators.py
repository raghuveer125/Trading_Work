"""
Indicator calculations for Layer 4a.
"""
from __future__ import annotations

from typing import Iterable

from bdts.processors.candle import Candle


def sma(values: Iterable[float], period: int) -> float:
    data = list(values)
    if period < 1:
        raise ValueError("period must be >= 1")
    if len(data) < period:
        raise ValueError("not enough values for SMA")
    window = data[-period:]
    return sum(window) / period


def ema(values: Iterable[float], period: int) -> float:
    data = list(values)
    if period < 1:
        raise ValueError("period must be >= 1")
    if not data:
        raise ValueError("values cannot be empty")
    alpha = 2.0 / (period + 1.0)
    result = data[0]
    for x in data[1:]:
        result = (x * alpha) + (result * (1.0 - alpha))
    return result


def rsi(closes: Iterable[float], period: int = 14) -> float:
    data = list(closes)
    if period < 1:
        raise ValueError("period must be >= 1")
    if len(data) <= period:
        raise ValueError("not enough data for RSI")

    gains: list[float] = []
    losses: list[float] = []
    for prev, cur in zip(data[:-1], data[1:]):
        delta = cur - prev
        gains.append(max(0.0, delta))
        losses.append(max(0.0, -delta))

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for g, l in zip(gains[period:], losses[period:]):
        avg_gain = ((avg_gain * (period - 1)) + g) / period
        avg_loss = ((avg_loss * (period - 1)) + l) / period

    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def atr(candles: Iterable[Candle], period: int = 14) -> float:
    data = list(candles)
    if period < 1:
        raise ValueError("period must be >= 1")
    if len(data) <= period:
        raise ValueError("not enough candles for ATR")

    trs: list[float] = []
    for i, c in enumerate(data):
        if i == 0:
            tr = c.high - c.low
        else:
            prev_close = data[i - 1].close
            tr = max(c.high - c.low, abs(c.high - prev_close), abs(c.low - prev_close))
        trs.append(tr)

    value = sum(trs[:period]) / period
    for tr in trs[period:]:
        value = ((value * (period - 1)) + tr) / period
    return value


def hh_ll(candles: Iterable[Candle], lookback: int = 20) -> tuple[float, float]:
    data = list(candles)
    if lookback < 1:
        raise ValueError("lookback must be >= 1")
    if len(data) < lookback:
        raise ValueError("not enough candles for HH/LL")
    window = data[-lookback:]
    return max(c.high for c in window), min(c.low for c in window)
