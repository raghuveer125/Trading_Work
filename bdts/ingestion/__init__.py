"""
Canonical Layer 1: Data Ingestion Service.

Provides typed models, broker-facing fetchers, and payload normalization.
"""

from bdts.ingestion.fetchers import (
    FuturesFetcher,
    OptionChainFetcher,
    QuoteFetcher,
    VIXFetcher,
)
from bdts.ingestion.models import (
    FuturesSnapshot,
    OptionChainSnapshot,
    OptionContractSnapshot,
    QuoteSnapshot,
    VIXSnapshot,
)
from bdts.ingestion.normalizer import DataNormalizer

__all__ = [
    "DataNormalizer",
    "QuoteFetcher",
    "OptionChainFetcher",
    "VIXFetcher",
    "FuturesFetcher",
    "QuoteSnapshot",
    "OptionContractSnapshot",
    "OptionChainSnapshot",
    "VIXSnapshot",
    "FuturesSnapshot",
]
