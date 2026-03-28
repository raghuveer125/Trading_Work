"""
Typed data models for canonical Layer 1 (Data Ingestion Service).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal


OptionSide = Literal["CE", "PE"]


@dataclass(frozen=True)
class QuoteSnapshot:
    symbol: str
    index: str
    ltp: float
    bid: float
    ask: float
    timestamp: datetime


@dataclass(frozen=True)
class OptionContractSnapshot:
    index: str
    symbol: str
    strike: float
    side: OptionSide
    ltp: float
    oi: int
    oi_change: int
    volume: int
    iv: float
    expiry: str
    timestamp: datetime


@dataclass(frozen=True)
class OptionChainSnapshot:
    index: str
    timestamp: datetime
    contracts: list[OptionContractSnapshot]


@dataclass(frozen=True)
class VIXSnapshot:
    value: float
    timestamp: datetime


@dataclass(frozen=True)
class FuturesSnapshot:
    symbol: str
    index: str
    ltp: float
    timestamp: datetime
