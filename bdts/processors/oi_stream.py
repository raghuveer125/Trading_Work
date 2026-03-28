"""
Layer 4b stream processing from option-chain events to OI feature frames.
"""
from __future__ import annotations

from typing import Any

from bdts.processors.oi_engine import OIEngineConfig, OIFeatureEngine, OIFeatureFrame


class OIStreamProcessor:
    def __init__(self, config: OIEngineConfig | None = None) -> None:
        self._engine = OIFeatureEngine(config=config)
        self._underlying_by_index: dict[str, float] = {}

    def process_event(self, event: dict[str, Any]) -> OIFeatureFrame | None:
        stream = str(event.get("stream", "")).strip()
        if stream == "quote":
            self._sync_underlying(event)
            return None
        if stream not in {"option_chain", "market_option_chain"}:
            return None

        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip()
        if index and "underlying_ltp" not in payload:
            payload["underlying_ltp"] = self._underlying_by_index.get(index, 0.0)
        if "timestamp" not in payload:
            payload["timestamp"] = event.get("collected_at")
        payload["index"] = index or payload.get("index", "")
        if "expiry" not in payload:
            payload["expiry"] = str(payload.get("expiry", ""))
        return self._engine.process_option_chain_snapshot(payload)

    def _sync_underlying(self, event: dict[str, Any]) -> None:
        index = str(event.get("index", "")).strip()
        payload = event.get("payload", {}) or {}
        ltp = payload.get("ltp")
        if index and ltp is not None:
            try:
                self._underlying_by_index[index] = float(ltp)
            except Exception:
                return
