from __future__ import annotations

from datetime import datetime, timezone

from bdts.ingestion.models import QuoteSnapshot
from scripts.live_ingestion_smoke import _acceptable_smoke_issues, _payload_to_dict


def test_payload_to_dict_serializes_quote_snapshot_datetime():
    payload = QuoteSnapshot(
        symbol="NSE:RELIANCE-EQ",
        index="NIFTY50",
        ltp=2912.5,
        bid=2912.0,
        ask=2913.0,
        timestamp=datetime(2026, 3, 29, 12, 0, tzinfo=timezone.utc),
    )
    result = _payload_to_dict(payload)
    assert result["symbol"] == "NSE:RELIANCE-EQ"
    assert result["timestamp"] == "2026-03-29T12:00:00+00:00"


def test_acceptable_smoke_issues_allows_after_hours_bid_ask_warnings():
    issues = [
        "ask:price.zero_or_negative",
        "ask:sanity.crossed_market",
        "timestamp:timestamp.stale",
    ]
    assert _acceptable_smoke_issues({"symbol": "NSE:ADANIENT-EQ"}, issues) is True


def test_acceptable_smoke_issues_rejects_unexpected_validation_issue():
    issues = [
        "ltp:price.zero_or_negative",
    ]
    assert _acceptable_smoke_issues({"symbol": "NSE:ADANIENT-EQ"}, issues) is False
