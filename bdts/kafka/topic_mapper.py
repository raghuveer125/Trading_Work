"""
Topic mapping helpers for canonical Layer 3.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class KafkaTopicMapper:
    quotes: str = "market.quotes"
    option_chain: str = "market.optionchain"
    vix: str = "market.vix"
    futures: str = "market.futures"
    validated_prefix: str = "market.validated"
    rejected: str = "market.rejected"
    validated_ticks: str = "market.validated.ticks"
    validated_candles: str = "market.validated.candles"
    validated_options: str = "market.validated.options"
    rejected_ticks: str = "market.rejected.ticks"
    rejected_candles: str = "market.rejected.candles"
    rejected_options: str = "market.rejected.options"

    @classmethod
    def from_topics_dict(cls, topics: dict[str, str]) -> "KafkaTopicMapper":
        return cls(
            quotes=topics.get("market_quotes", "market.quotes"),
            option_chain=topics.get("market_option_chain", "market.optionchain"),
            vix=topics.get("market_vix", "market.vix"),
            futures=topics.get("market_futures", "market.futures"),
            validated_prefix=topics.get("market_validated", "market.validated"),
            rejected=topics.get("market_rejected", "market.rejected"),
            validated_ticks=topics.get("market_validated_ticks", "market.validated.ticks"),
            validated_candles=topics.get("market_validated_candles", "market.validated.candles"),
            validated_options=topics.get("market_validated_options", "market.validated.options"),
            rejected_ticks=topics.get("market_rejected_ticks", "market.rejected.ticks"),
            rejected_candles=topics.get("market_rejected_candles", "market.rejected.candles"),
            rejected_options=topics.get("market_rejected_options", "market.rejected.options"),
        )

    def raw_topic(self, stream: str) -> str:
        if stream == "quote":
            return self.quotes
        if stream == "option_chain":
            return self.option_chain
        if stream == "vix":
            return self.vix
        if stream == "futures":
            return self.futures
        raise ValueError(f"unknown stream: {stream}")

    def validated_topic(self, stream: str) -> str:
        return f"{self.validated_prefix}.{stream}"

    def validated_contract_topic(self, payload_type: str) -> str:
        if payload_type == "tick":
            return self.validated_ticks
        if payload_type == "candle":
            return self.validated_candles
        if payload_type == "option_chain":
            return self.validated_options
        raise ValueError(f"unknown payload type: {payload_type}")

    def rejected_contract_topic(self, payload_type: str) -> str:
        if payload_type == "tick":
            return self.rejected_ticks
        if payload_type == "candle":
            return self.rejected_candles
        if payload_type == "option_chain":
            return self.rejected_options
        return self.rejected
