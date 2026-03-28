"""
Fetcher layer for canonical Layer 1 (Data Ingestion Service).
"""
from __future__ import annotations

from typing import Any, Mapping, Protocol, Sequence

from bdts.ingestion.models import (
    FuturesSnapshot,
    OptionChainSnapshot,
    QuoteSnapshot,
    VIXSnapshot,
)
from bdts.ingestion.normalizer import DataNormalizer


class FyersConnector(Protocol):
    """Broker adapter contract required by ingestion fetchers."""

    def get_quote(self, symbol: str) -> Mapping[str, Any]: ...

    def get_option_chain(self, index: str) -> Mapping[str, Any]: ...

    def get_vix(self) -> Mapping[str, Any]: ...

    def get_futures(self, index: str) -> Mapping[str, Any]: ...

    def get_history(self, symbol: str, resolution: str, count: int) -> Sequence[Mapping[str, Any]]: ...


class QuoteFetcher:
    def __init__(self, connector: FyersConnector, normalizer: DataNormalizer | None = None) -> None:
        self._connector = connector
        self._normalizer = normalizer or DataNormalizer()

    def fetch(self, index: str, symbol: str) -> QuoteSnapshot:
        return self._normalizer.normalize_quote(index=index, raw=self._connector.get_quote(symbol))


class OptionChainFetcher:
    def __init__(self, connector: FyersConnector, normalizer: DataNormalizer | None = None) -> None:
        self._connector = connector
        self._normalizer = normalizer or DataNormalizer()

    def fetch(self, index: str) -> OptionChainSnapshot:
        payload = self._connector.get_option_chain(index)
        contracts = payload.get("contracts", [])
        as_of = payload.get("timestamp") or payload.get("as_of")
        return self._normalizer.normalize_option_chain(index=index, raw_contracts=contracts, as_of=as_of)


class VIXFetcher:
    def __init__(self, connector: FyersConnector, normalizer: DataNormalizer | None = None) -> None:
        self._connector = connector
        self._normalizer = normalizer or DataNormalizer()

    def fetch(self) -> VIXSnapshot:
        return self._normalizer.normalize_vix(self._connector.get_vix())


class FuturesFetcher:
    def __init__(self, connector: FyersConnector, normalizer: DataNormalizer | None = None) -> None:
        self._connector = connector
        self._normalizer = normalizer or DataNormalizer()

    def fetch(self, index: str) -> FuturesSnapshot:
        return self._normalizer.normalize_futures(index=index, raw=self._connector.get_futures(index))
