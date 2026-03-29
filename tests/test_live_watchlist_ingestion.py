from __future__ import annotations

import scripts.live_watchlist_ingestion as live_watchlist_ingestion
from bdts.db.watchlist import watchlist_from_sources


def test_watchlist_falls_back_to_index(monkeypatch):
    monkeypatch.setattr(live_watchlist_ingestion, "runtime_watchlist", lambda: ("NSE:NIFTY50-INDEX",))
    assert live_watchlist_ingestion._watchlist() == ["NSE:NIFTY50-INDEX"]


def test_watchlist_parses_multiple_symbols(monkeypatch):
    monkeypatch.setattr(
        live_watchlist_ingestion,
        "runtime_watchlist",
        lambda: ("NSE:NIFTY50-INDEX", "NSE:RELIANCE-EQ"),
    )
    assert live_watchlist_ingestion._watchlist() == ["NSE:NIFTY50-INDEX", "NSE:RELIANCE-EQ"]


def test_watchlist_prefers_db_symbols():
    assert watchlist_from_sources(
        "NSE:TCS-EQ,NSE:INFY-EQ",
        db_symbols=("NSE:RELIANCE-EQ", "NSE:IRFC-EQ"),
    ) == ("NSE:RELIANCE-EQ", "NSE:IRFC-EQ")
