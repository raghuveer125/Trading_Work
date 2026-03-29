from __future__ import annotations

from bdts.db import canonical_index_name, fyers_symbol_for_equity
from scripts import index_db_tool


def test_canonical_index_name_maps_common_aliases():
    assert canonical_index_name("nifty") == "NIFTY50"
    assert canonical_index_name("Nifty50") == "NIFTY50"
    assert canonical_index_name("NIFTY BANK") == "BANKNIFTY"
    assert canonical_index_name("bse sensex") == "SENSEX"


def test_fyers_symbol_for_equity_keeps_exchange_and_suffix():
    assert fyers_symbol_for_equity("RELIANCE") == "NSE:RELIANCE-EQ"
    assert fyers_symbol_for_equity("m&m") == "NSE:M&M-EQ"


def test_fetch_nse_csv_parses_index_rows(monkeypatch):
    csv_text = "\n".join(
        [
            "Company Name,Industry,Symbol,Series,ISIN Code",
            "Reliance Industries Ltd.,Oil Gas,RELIANCE,EQ,INE002A01018",
            "Infosys Ltd.,Information Technology,INFY,EQ,INE009A01021",
        ]
    )

    class FakeResponse:
        text = csv_text

        def raise_for_status(self) -> None:
            return None

    class FakeSession:
        def get(self, url: str, timeout: int = 30):  # noqa: ARG002
            return FakeResponse()

    monkeypatch.setattr(index_db_tool, "_session", lambda: FakeSession())

    members = index_db_tool.fetch_index_members("NIFTY50")

    assert len(members) == 2
    assert members[0].symbol == "RELIANCE"
    assert members[0].fyers_symbol == "NSE:RELIANCE-EQ"
    assert members[1].symbol == "INFY"


def test_fetch_sensex_uses_expected_curated_constituents(monkeypatch):
    html = "<html><body>" + "".join(company for _, company in index_db_tool.SENSEX_MEMBERS[:25]) + "</body></html>"

    class FakeResponse:
        text = html

        def raise_for_status(self) -> None:
            return None

    class FakeSession:
        def get(self, url: str, timeout: int = 30):  # noqa: ARG002
            return FakeResponse()

    monkeypatch.setattr(index_db_tool, "_session", lambda: FakeSession())

    members = index_db_tool.fetch_index_members("SENSEX")

    assert len(members) == 30
    assert members[0].symbol == "ADANIPORTS"
    assert members[-1].symbol == "ULTRACEMCO"
