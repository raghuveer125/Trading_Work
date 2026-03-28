"""
Canonical Layer 1 Tests — Data Ingestion Service.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from bdts.ingestion import (
    DataNormalizer,
    FuturesFetcher,
    OptionChainFetcher,
    QuoteFetcher,
    VIXFetcher,
)


class _FakeConnector:
    def get_quote(self, symbol: str):
        return {
            "symbol": symbol,
            "ltp": 22543.25,
            "bid": 22543.0,
            "ask": 22543.5,
            "change": 120.4,
            "ltq": 75,
            "timestamp": 1711600000,
        }

    def get_option_chain(self, index: str):
        return {
            "timestamp": 1711600020,
            "underlying_ltp": 24505,
            "is_expiry_day": True,
            "session_state": "regular",
            "contracts": [
                {
                    "symbol": f"{index}24500CE",
                    "strike": 24500,
                    "side": "CE",
                    "ltp": 110.5,
                    "oi": 245000,
                    "oich": 1200,
                    "volume": 8400,
                    "volume_delta": 560,
                    "iv": 18.2,
                    "delta": 0.52,
                    "gamma": 0.01,
                    "theta": -4.1,
                    "vega": 9.2,
                    "change": 8.1,
                    "expiry": "2026-04-02",
                },
                {
                    "symbol": f"{index}24500PE",
                    "strike": 24500,
                    "side": "PE",
                    "ltp": 98.25,
                    "oi": 220500,
                    "oich": -400,
                    "volume": 7300,
                    "volume_delta": -120,
                    "iv": 17.8,
                    "delta": -0.48,
                    "gamma": 0.01,
                    "theta": -3.8,
                    "vega": 8.9,
                    "change": -5.2,
                    "expiry": "2026-04-02",
                },
            ],
        }

    def get_vix(self):
        return {"vix": 13.7, "timestamp": 1711600050}

    def get_futures(self, index: str):
        return {
            "symbol": f"{index}-FUT",
            "last_price": 22581.1,
            "change": 45.2,
            "underlying_ltp": 22540.0,
            "timestamp": 1711600099,
        }

    def get_history(self, symbol: str, resolution: str, count: int):
        return []


class TestDataNormalizer:
    def test_normalize_quote_maps_fields(self):
        raw = {
            "ticker": "NSE:NIFTY50-INDEX",
            "last_price": 22300.5,
            "bid_price": 22300.2,
            "ask_price": 22300.8,
            "ts": 1711600000000,  # ms
        }
        quote = DataNormalizer.normalize_quote(index="NIFTY50", raw=raw)
        assert quote.symbol == "NSE:NIFTY50-INDEX"
        assert quote.ltp == 22300.5
        assert quote.bid == 22300.2
        assert quote.ask == 22300.8
        assert quote.change == 0.0
        assert quote.last_traded_qty == 0
        assert quote.timestamp.tzinfo is not None

    def test_normalize_quote_rejects_non_positive_ltp(self):
        raw = {"symbol": "X", "ltp": 0, "timestamp": 1711600000}
        with pytest.raises(ValueError):
            DataNormalizer.normalize_quote(index="NIFTY50", raw=raw)

    def test_normalize_option_chain_builds_typed_contracts(self):
        as_of = datetime(2026, 3, 28, 9, 30, tzinfo=timezone.utc)
        chain = DataNormalizer.normalize_option_chain(
            index="BANKNIFTY",
            as_of=as_of,
            raw_contracts=[
                {"strike": 51000, "side": "CE", "ltp": 120, "oi": 1000, "volume": 200, "iv": 14.5},
                {"strike": 51000, "side": "PE", "ltp": 95, "oi": 1100, "volume": 250, "iv": 15.1},
            ],
        )
        assert chain.index == "BANKNIFTY"
        assert len(chain.contracts) == 2
        assert chain.contracts[0].side == "CE"
        assert chain.contracts[1].side == "PE"
        assert chain.underlying_ltp == 0.0
        assert chain.atm_strike == 0.0
        assert chain.session_state == "regular"
        assert chain.is_expiry_day is False

    def test_normalize_option_contract_rejects_invalid_side(self):
        as_of = datetime(2026, 3, 28, tzinfo=timezone.utc)
        with pytest.raises(ValueError):
            DataNormalizer.normalize_option_contract(
                index="NIFTY50",
                raw={"strike": 22000, "side": "CALL", "ltp": 100},
                default_ts=as_of,
            )

    def test_normalize_vix_rejects_zero(self):
        with pytest.raises(ValueError):
            DataNormalizer.normalize_vix({"value": 0, "timestamp": 1711600000})

    def test_normalize_futures_parses_iso_timestamp(self):
        snap = DataNormalizer.normalize_futures(
            index="NIFTY50",
            raw={
                "symbol": "NIFTY50-FUT",
                "ltp": 22444.6,
                "timestamp": "2026-03-28T10:10:00Z",
            },
        )
        assert snap.symbol == "NIFTY50-FUT"
        assert snap.ltp == 22444.6
        assert snap.change == 0.0
        assert snap.timestamp.tzinfo is not None

    def test_normalize_option_chain_atm_depth_selection(self):
        as_of = datetime(2026, 3, 28, 9, 30, tzinfo=timezone.utc)
        chain = DataNormalizer.normalize_option_chain(
            index="NIFTY50",
            as_of=as_of,
            underlying_ltp=24510,
            atm_depth=1,
            raw_contracts=[
                {"strike": 24300, "side": "CE", "ltp": 200, "oi": 1000, "volume": 200, "iv": 14.5},
                {"strike": 24400, "side": "CE", "ltp": 170, "oi": 1000, "volume": 200, "iv": 14.5},
                {"strike": 24500, "side": "CE", "ltp": 140, "oi": 1000, "volume": 200, "iv": 14.5},
                {"strike": 24600, "side": "CE", "ltp": 110, "oi": 1000, "volume": 200, "iv": 14.5},
                {"strike": 24700, "side": "CE", "ltp": 90, "oi": 1000, "volume": 200, "iv": 14.5},
            ],
        )
        assert chain.atm_strike == 24500
        assert sorted({c.strike for c in chain.contracts}) == [24400, 24500, 24600]
        assert chain.depth == 1


class TestFetchers:
    def test_quote_fetcher(self):
        fetcher = QuoteFetcher(connector=_FakeConnector())
        result = fetcher.fetch(index="NIFTY50", symbol="NSE:NIFTY50-INDEX")
        assert result.index == "NIFTY50"
        assert result.ltp > 0
        assert result.change == 120.4
        assert result.last_traded_qty == 75

    def test_option_chain_fetcher(self):
        fetcher = OptionChainFetcher(connector=_FakeConnector(), atm_depth=0)
        result = fetcher.fetch(index="NIFTY50")
        assert result.index == "NIFTY50"
        assert len(result.contracts) == 2
        assert {c.side for c in result.contracts} == {"CE", "PE"}
        assert result.underlying_ltp == 24505.0
        assert result.atm_strike == 24500.0
        assert result.depth == 0
        assert result.is_expiry_day is True
        assert result.session_state == "regular"
        assert result.contracts[0].delta == 0.52
        assert result.contracts[0].volume_delta == 560

    def test_vix_fetcher(self):
        fetcher = VIXFetcher(connector=_FakeConnector())
        result = fetcher.fetch()
        assert result.value == 13.7

    def test_futures_fetcher(self):
        fetcher = FuturesFetcher(connector=_FakeConnector())
        result = fetcher.fetch(index="NIFTY50")
        assert result.symbol == "NIFTY50-FUT"
        assert result.ltp == 22581.1
        assert result.change == 45.2
        assert result.underlying_ltp == 22540.0
        assert round(result.basis, 1) == 41.1
        assert result.basis_pct > 0
