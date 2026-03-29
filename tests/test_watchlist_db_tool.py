from __future__ import annotations

import json
import sys

import scripts.watchlist_db_tool as watchlist_db_tool


def test_load_index_replaces_existing_symbols(monkeypatch, capsys):
    monkeypatch.setattr(watchlist_db_tool, "sync_ensure_schema", lambda cfg: None)
    monkeypatch.setattr(watchlist_db_tool, "sync_ensure_index_schema", lambda cfg: None)
    monkeypatch.setattr(
        watchlist_db_tool,
        "sync_list_members",
        lambda cfg, index_name: [
            type("M", (), {"fyers_symbol": "NSE:RELIANCE-EQ"})(),
            type("M", (), {"fyers_symbol": "NSE:INFY-EQ"})(),
        ],
    )
    monkeypatch.setattr(
        watchlist_db_tool,
        "sync_list_active_symbols",
        lambda cfg: ("NSE:TCS-EQ", "NSE:HDFCBANK-EQ"),
    )
    deactivated: list[str] = []
    monkeypatch.setattr(
        watchlist_db_tool,
        "sync_deactivate_symbol",
        lambda cfg, symbol: deactivated.append(symbol) or True,
    )
    monkeypatch.setattr(watchlist_db_tool, "sync_add_symbols", lambda cfg, symbols: len(tuple(symbols)))

    argv = sys.argv[:]
    try:
        sys.argv = ["watchlist_db_tool.py", "--env-file", ".env", "load-index", "NIFTY50", "--replace"]
        rc = watchlist_db_tool.main()
    finally:
        sys.argv = argv

    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["ok"] is True
    assert out["index_name"] == "NIFTY50"
    assert out["count"] == 2
    assert out["replaced"] is True
    assert out["deactivated"] == 2
    assert deactivated == ["NSE:TCS-EQ", "NSE:HDFCBANK-EQ"]


def test_load_index_without_members_returns_error(monkeypatch, capsys):
    monkeypatch.setattr(watchlist_db_tool, "sync_ensure_schema", lambda cfg: None)
    monkeypatch.setattr(watchlist_db_tool, "sync_ensure_index_schema", lambda cfg: None)
    monkeypatch.setattr(watchlist_db_tool, "sync_list_members", lambda cfg, index_name: [])
    monkeypatch.setattr(watchlist_db_tool, "sync_list_active_symbols", lambda cfg: ())
    monkeypatch.setattr(watchlist_db_tool, "sync_add_symbols", lambda cfg, symbols: 0)

    argv = sys.argv[:]
    try:
        sys.argv = ["watchlist_db_tool.py", "--env-file", ".env", "load-index", "SENSEX"]
        rc = watchlist_db_tool.main()
    finally:
        sys.argv = argv

    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert out["ok"] is False
    assert "No active members stored" in out["error"]
