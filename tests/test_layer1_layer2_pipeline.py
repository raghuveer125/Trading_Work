"""
Layer 1 -> Layer 2 integration tests.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.ingestion import IngestionPipeline
from bdts.validation import ValidationService


class _ConnectorOK:
    def get_quote(self, symbol: str):
        return {
            "symbol": symbol,
            "ltp": 22500.0,
            "bid": 22499.8,
            "ask": 22500.2,
            "timestamp": 1711600000,
        }

    def get_option_chain(self, index: str):
        return {
            "timestamp": 1711600000,
            "contracts": [
                {
                    "symbol": f"{index}24500CE",
                    "strike": 24500,
                    "side": "CE",
                    "ltp": 120.0,
                    "oi": 2000,
                    "oich": 100,
                    "volume": 1500,
                    "iv": 15.5,
                    "expiry": "2026-04-02",
                }
            ],
        }

    def get_vix(self):
        return {"vix": 13.2, "timestamp": 1711600000}

    def get_futures(self, index: str):
        return {"symbol": f"{index}-FUT", "last_price": 22520.0, "timestamp": 1711600000}

    def get_history(self, symbol: str, resolution: str, count: int):
        return []


class _ConnectorBadQuote(_ConnectorOK):
    def get_quote(self, symbol: str):
        payload = super().get_quote(symbol)
        payload["ltp"] = 0.0
        return payload


class _ConnectorRaisesOptionChain(_ConnectorOK):
    def get_option_chain(self, index: str):
        raise RuntimeError("broker timeout")


def _fixed_now() -> datetime:
    # Near payload timestamp so normal cases are not stale.
    return datetime.fromtimestamp(1711600010, tz=timezone.utc)


class TestLayer1Layer2Pipeline:
    def test_collect_index_all_pass(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorOK(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index(
            index="NIFTY50",
            quote_symbol="NSE:NIFTY50-INDEX",
            now=_fixed_now(),
        )
        assert len(bundle.items) == 4
        assert len(bundle.accepted) == 4
        assert len(bundle.rejected) == 0
        assert bundle.ready_for_publish is True

    def test_collect_index_rejects_zero_price(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorBadQuote(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index(
            index="NIFTY50",
            quote_symbol="NSE:NIFTY50-INDEX",
            now=_fixed_now(),
        )
        assert len(bundle.rejected) == 1
        quote = next(item for item in bundle.items if item.stream == "quote")
        assert quote.report.primary_reason == "price.zero_or_negative"
        assert bundle.ready_for_publish is False

    def test_collect_index_marks_fetch_errors(self):
        pipeline = IngestionPipeline.from_connector(
            connector=_ConnectorRaisesOptionChain(),
            validator=ValidationService(max_staleness_seconds=30),
        )
        bundle = pipeline.collect_index(
            index="NIFTY50",
            quote_symbol="NSE:NIFTY50-INDEX",
            now=_fixed_now(),
        )
        chain = next(item for item in bundle.items if item.stream == "option_chain")
        assert chain.passed is False
        assert chain.report.primary_reason == "ingestion.fetch_error"
        assert bundle.ready_for_publish is False
