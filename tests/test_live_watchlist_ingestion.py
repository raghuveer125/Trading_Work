from __future__ import annotations

from scripts.live_watchlist_ingestion import _watchlist


def test_watchlist_falls_back_to_index(monkeypatch):
    monkeypatch.delenv("FYERS_WATCHLIST", raising=False)
    assert _watchlist() == ["NSE:NIFTY50-INDEX"]


def test_watchlist_parses_multiple_symbols(monkeypatch):
    monkeypatch.setenv("FYERS_WATCHLIST", "NSE:NIFTY50-INDEX, NSE:RELIANCE-EQ")
    assert _watchlist() == ["NSE:NIFTY50-INDEX", "NSE:RELIANCE-EQ"]
