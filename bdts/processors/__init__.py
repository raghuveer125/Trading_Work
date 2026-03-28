"""
Canonical Layer 4 processors.
"""

from bdts.processors.candle import Candle, CandleBuilder, Tick
from bdts.processors.auto_heal import AutoHealingCandleProcessor, CandleBackfillProvider
from bdts.processors.feature_engine import FeatureFrame, IndicatorSpec, RollingFeatureEngine
from bdts.processors.feature_publisher import FeaturePublisher
from bdts.processors.indicators import atr, ema, hh_ll, rsi, sma
from bdts.processors.stream_processor import FeatureStreamProcessor

__all__ = [
    "Tick",
    "Candle",
    "CandleBuilder",
    "CandleBackfillProvider",
    "AutoHealingCandleProcessor",
    "IndicatorSpec",
    "FeatureFrame",
    "RollingFeatureEngine",
    "FeatureStreamProcessor",
    "FeaturePublisher",
    "sma",
    "ema",
    "rsi",
    "atr",
    "hh_ll",
]
