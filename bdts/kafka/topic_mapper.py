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

    @classmethod
    def from_topics_dict(cls, topics: dict[str, str]) -> "KafkaTopicMapper":
        return cls(
            quotes=topics.get("market_quotes", "market.quotes"),
            option_chain=topics.get("market_option_chain", "market.optionchain"),
            vix=topics.get("market_vix", "market.vix"),
            futures=topics.get("market_futures", "market.futures"),
            validated_prefix=topics.get("market_validated", "market.validated"),
            rejected=topics.get("market_rejected", "market.rejected"),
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
