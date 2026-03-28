"""
Kafka-event to feature-frame stream processing for Layer 4a.
"""
from __future__ import annotations

from datetime import datetime

from bdts.processors.auto_heal import AutoHealingCandleProcessor, CandleBackfillProvider
from bdts.processors.candle import CandleBuilder, Tick
from bdts.processors.feature_engine import FeatureFrame, IndicatorSpec, RollingFeatureEngine


def _parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class FeatureStreamProcessor:
    """
    Consumes Kafka market quote events and emits feature frames.
    """

    def __init__(
        self,
        backfill_provider: CandleBackfillProvider,
        indicators: list[IndicatorSpec],
        config_version: str = "v1",
    ) -> None:
        self._healers: dict[str, AutoHealingCandleProcessor] = {}
        self._engines: dict[str, RollingFeatureEngine] = {}
        self._backfill_provider = backfill_provider
        self._indicators = indicators
        self._config_version = config_version

    def process_market_event(self, event: dict) -> list[FeatureFrame]:
        stream = str(event.get("stream", ""))
        if stream != "quote":
            return []

        payload = event.get("payload", {})
        symbol = str(payload.get("symbol", "")).strip()
        index = str(event.get("index", payload.get("index", ""))).strip()
        if not symbol or not index:
            return []

        ts = _parse_ts(str(payload["timestamp"]))
        price = float(payload["ltp"])
        volume = int(payload.get("last_traded_qty", payload.get("ltq", 0)))
        tick = Tick(symbol=symbol, index=index, price=price, volume=volume, timestamp=ts)

        key = f"{index}:{symbol}"
        healer = self._healers.get(key)
        if healer is None:
            healer = AutoHealingCandleProcessor(
                builder=CandleBuilder(),
                backfill_provider=self._backfill_provider,
            )
            self._healers[key] = healer

        engine = self._engines.get(key)
        if engine is None:
            engine = RollingFeatureEngine(
                indicators=self._indicators,
                config_version=self._config_version,
            )
            self._engines[key] = engine

        candles = healer.ingest_tick(tick)
        features: list[FeatureFrame] = []
        for candle in candles:
            features.extend(engine.on_candle_1m(candle))
        return features
