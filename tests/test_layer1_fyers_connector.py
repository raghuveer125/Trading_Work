"""
Layer 1 live Fyers connector tests.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

import pytest
import requests

from bdts.ingestion import (
    AuthManager,
    FyersConnectorSettings,
    HeartbeatPublisher,
    HistoryFetcher,
    LiveFyersConnector,
    RetryManager,
    SelfHealingFyersIngestionEngine,
    TickNormalizer,
    TickPublisher,
    map_provider_error,
)
from bdts.kafka import InMemoryProducer


class _AuthClient:
    def __init__(self, valid_tokens: set[str], refresh_token: str = "", login_token: str = "") -> None:
        self.valid_tokens = valid_tokens
        self.refresh_token = refresh_token
        self.login_token = login_token
        self.refresh_calls = 0
        self.login_calls = 0

    def validate_access_token(self, token: str) -> bool:
        return token in self.valid_tokens

    def refresh_access_token(self) -> str | None:
        self.refresh_calls += 1
        return self.refresh_token

    def login(self) -> str | None:
        self.login_calls += 1
        return self.login_token


@dataclass
class _FakeResponse:
    status_code: int
    payload: Mapping[str, Any]
    content: bytes = b"{}"

    def json(self) -> Mapping[str, Any]:
        return self.payload


class _FakeSession:
    def __init__(self, results: list[Any]) -> None:
        self._results = list(results)
        self.calls = 0
        self.last_kwargs: dict[str, Any] = {}

    def request(self, **kwargs: Any) -> _FakeResponse:
        self.calls += 1
        self.last_kwargs = dict(kwargs)
        nxt = self._results.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt


class _ConnectorForHistory:
    def get_quote(self, symbol: str):
        return {"symbol": symbol, "ltp": 1, "timestamp": 1}

    def get_option_chain(self, index: str):
        return {}

    def get_vix(self):
        return {}

    def get_futures(self, index: str):
        return {}

    def get_history(self, symbol: str, resolution: str, count: int):
        return [
            {"ltp": 22500.5, "timestamp": 1711600000, "bid": 22500.0, "ask": 22501.0},
            {"ltp": 22501.5, "timestamp": 1711600060, "bid": 22501.0, "ask": 22502.0},
        ]


class _FakeWebSocket:
    def __init__(self) -> None:
        self.connected_with = ""
        self.subscribed: tuple[str, ...] = ()
        self.closed = False

    def connect(self, access_token: str) -> None:
        self.connected_with = access_token

    def subscribe(self, symbols):
        self.subscribed = tuple(symbols)

    def run_forever(self, on_tick):
        on_tick(
            {
                "symbol": "NSE:RELIANCE-EQ",
                "ltp": 2912.0,
                "volume": 1200,
                "bid": 2911.9,
                "ask": 2912.2,
                "timestamp": 1711600000,
            }
        )

    def close(self) -> None:
        self.closed = True


def _base_settings() -> FyersConnectorSettings:
    return FyersConnectorSettings(
        client_id="client",
        secret_key="secret",
        redirect_uri="http://localhost/cb",
        access_token="valid_token",
        watchlist=("NSE:RELIANCE-EQ",),
        rest_base_url="https://example.test",
        retry_backoff_seconds=(0.0, 0.0),
    )


def test_settings_from_env_parses_watchlist_and_client_fallback():
    settings = FyersConnectorSettings.from_env(
        {
            "FYERS_APP_ID": "legacy_id",
            "FYERS_SECRET_KEY": "secret",
            "FYERS_REDIRECT_URI": "http://localhost/cb",
            "FYERS_ACCESS_TOKEN": "access",
            "FYERS_WATCHLIST": "NSE:RELIANCE-EQ, NSE:TCS-EQ",
        }
    )
    assert settings.client_id == "legacy_id"
    assert settings.watchlist == ("NSE:RELIANCE-EQ", "NSE:TCS-EQ")


def test_auth_manager_refresh_then_login_flow():
    auth_client = _AuthClient(valid_tokens={"fresh_token"}, refresh_token="", login_token="fresh_token")
    manager = AuthManager(client=auth_client, initial_access_token="expired")
    assert manager.ensure_valid_token() == "fresh_token"
    assert auth_client.refresh_calls == 1
    assert auth_client.login_calls == 1


def test_map_provider_error_contract():
    assert map_provider_error(http_status=401) == "refresh_token"
    assert map_provider_error(http_status=503) == "retry"
    assert map_provider_error(code="INVALID_SYMBOL") == "skip"
    assert map_provider_error(code="UNKNOWN") == "fail"


def test_retry_manager_retries_then_succeeds():
    attempts = {"count": 0}
    manager = RetryManager(backoff_seconds=(0.0, 0.0))

    def _operation():
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("bad")
        return "ok"

    with pytest.raises(RuntimeError):
        manager.run(_operation)

    def _retryable():
        attempts["count"] += 1
        if attempts["count"] < 5:
            raise Exception("bad")
        return "done"

    # Only RetryableIngestionError triggers retries.
    from bdts.ingestion.fyers_live import RetryableIngestionError

    attempts["count"] = 0

    def _retryable_correct():
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RetryableIngestionError("retry")
        return "done"

    assert manager.run(_retryable_correct) == "done"


def test_live_connector_retries_network_and_returns_data():
    auth_client = _AuthClient(valid_tokens={"valid_token"})
    auth = AuthManager(client=auth_client, initial_access_token="valid_token")
    session = _FakeSession(
        [
            requests.ConnectionError("offline"),
            _FakeResponse(200, {"data": {"symbol": "NSE:RELIANCE-EQ", "ltp": 2910.0}}),
        ]
    )
    connector = LiveFyersConnector(
        settings=_base_settings(),
        auth_manager=auth,
        session=session,  # type: ignore[arg-type]
        retry_manager=RetryManager(backoff_seconds=(0.0,)),
    )
    payload = connector.get_quote("NSE:RELIANCE-EQ")
    assert payload["symbol"] == "NSE:RELIANCE-EQ"
    assert session.calls == 2
    headers = session.last_kwargs["headers"]
    assert headers["Authorization"] == "client:valid_token"
    assert headers["version"] == "3"


def test_live_connector_unwraps_fyers_quote_shape():
    auth_client = _AuthClient(valid_tokens={"valid_token"})
    auth = AuthManager(client=auth_client, initial_access_token="valid_token")
    session = _FakeSession(
        [
            _FakeResponse(
                200,
                {
                    "code": 200,
                    "d": [
                        {
                            "n": "NSE:NIFTY50-INDEX",
                            "v": {
                                "symbol": "NSE:NIFTY50-INDEX",
                                "lp": 22819.6,
                                "bid": 0,
                                "ask": 0,
                                "ch": -486.85,
                                "tt": "1774742400",
                            },
                        }
                    ],
                },
            )
        ]
    )
    connector = LiveFyersConnector(
        settings=_base_settings(),
        auth_manager=auth,
        session=session,  # type: ignore[arg-type]
        retry_manager=RetryManager(backoff_seconds=(0.0,)),
    )
    payload = connector.get_quote("NSE:NIFTY50-INDEX")
    assert payload["symbol"] == "NSE:NIFTY50-INDEX"
    assert payload["ltp"] == 22819.6
    assert payload["timestamp"] == "1774742400"


def test_normalizer_accepts_numeric_string_timestamp():
    from bdts.ingestion.normalizer import DataNormalizer

    quote = DataNormalizer.normalize_quote(
        index="NIFTY50",
        raw={
            "symbol": "NSE:NIFTY50-INDEX",
            "ltp": 22819.6,
            "bid": 0,
            "ask": 0,
            "timestamp": "1774742400",
        },
    )
    assert quote.timestamp.isoformat() == "2026-03-29T00:00:00+00:00"


def test_live_connector_refreshes_token_on_auth_error():
    auth_client = _AuthClient(valid_tokens={"new_token"}, refresh_token="new_token")
    auth = AuthManager(client=auth_client, initial_access_token="old_token")
    session = _FakeSession(
        [
            _FakeResponse(401, {"code": "AUTH_ERROR", "message": "expired"}),
            _FakeResponse(200, {"data": {"symbol": "NSE:RELIANCE-EQ", "ltp": 2910.0}}),
        ]
    )
    connector = LiveFyersConnector(
        settings=_base_settings(),
        auth_manager=auth,
        session=session,  # type: ignore[arg-type]
        retry_manager=RetryManager(backoff_seconds=(0.0,)),
    )
    payload = connector.get_quote("NSE:RELIANCE-EQ")
    assert payload["ltp"] == 2910.0
    assert auth_client.refresh_calls >= 1


def test_tick_stream_engine_publishes_tick_and_heartbeat():
    auth_client = _AuthClient(valid_tokens={"live_token"})
    auth = AuthManager(client=auth_client, initial_access_token="live_token")
    producer = InMemoryProducer()
    engine = SelfHealingFyersIngestionEngine(
        auth_manager=auth,
        websocket_client=_FakeWebSocket(),
        tick_publisher=TickPublisher(producer),
        heartbeat_publisher=HeartbeatPublisher(producer),
        watchlist=("NSE:RELIANCE-EQ",),
        tick_normalizer=TickNormalizer(),
        retry_manager=RetryManager(backoff_seconds=(0.0,)),
        heartbeat_interval_seconds=5,
    )
    engine.connect_and_stream()
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.ticks" in topics
    assert "system.heartbeat" in topics


def test_history_fetcher_normalizes_batch_rows():
    fetcher = HistoryFetcher(connector=_ConnectorForHistory())
    rows = fetcher.fetch_quotes(
        index="NIFTY50",
        symbol="NSE:NIFTY50-INDEX",
        resolution="1",
        count=2,
    )
    assert len(rows) == 2
    assert rows[0].symbol == "NSE:NIFTY50-INDEX"
    assert rows[0].ltp > 0
