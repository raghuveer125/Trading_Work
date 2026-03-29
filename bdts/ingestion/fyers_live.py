"""
Layer 1 live Fyers connector and self-healing tick ingestion components.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import os
import time
from typing import Any, Callable, Mapping, Protocol, Sequence

import requests

from bdts.kafka.producer import MessageProducer


ACTION_RETRY = "retry"
ACTION_REFRESH_TOKEN = "refresh_token"
ACTION_SKIP = "skip"
ACTION_FAIL = "fail"


def _parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        ts = value / 1000.0 if value > 10_000_000_000 else float(value)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    raise ValueError("timestamp missing or invalid")


def map_provider_error(code: str | None = None, http_status: int | None = None) -> str:
    normalized = (code or "").upper()
    if http_status in {401, 403}:
        return ACTION_REFRESH_TOKEN
    if http_status is not None and http_status >= 500:
        return ACTION_RETRY
    if http_status == 429:
        return ACTION_RETRY
    if "AUTH" in normalized or "TOKEN" in normalized:
        return ACTION_REFRESH_TOKEN
    if "NETWORK" in normalized or "TIMEOUT" in normalized:
        return ACTION_RETRY
    if "INVALID_SYMBOL" in normalized or "SYMBOL" in normalized:
        return ACTION_SKIP
    return ACTION_FAIL


@dataclass(frozen=True)
class FyersConnectorSettings:
    client_id: str
    secret_key: str
    redirect_uri: str
    access_token: str
    watchlist: tuple[str, ...]
    rest_base_url: str = "https://api-t1.fyers.in"
    request_timeout_seconds: float = 5.0
    retry_backoff_seconds: tuple[float, ...] = (1.0, 2.0, 5.0, 10.0, 30.0)
    heartbeat_interval_seconds: int = 5

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "FyersConnectorSettings":
        source = env or os.environ

        def _required(*keys: str) -> str:
            for key in keys:
                value = source.get(key, "").strip()
                if value:
                    return value
            raise ValueError(f"missing required environment keys: {', '.join(keys)}")

        watchlist_raw = source.get("FYERS_WATCHLIST", "").strip()
        watchlist = tuple(item.strip() for item in watchlist_raw.split(",") if item.strip())
        return cls(
            client_id=_required("FYERS_CLIENT_ID", "FYERS_APP_ID"),
            secret_key=_required("FYERS_SECRET_KEY"),
            redirect_uri=_required("FYERS_REDIRECT_URI"),
            access_token=source.get("FYERS_ACCESS_TOKEN", "").strip(),
            watchlist=watchlist,
        )


class AuthClient(Protocol):
    def validate_access_token(self, token: str) -> bool: ...

    def refresh_access_token(self) -> str | None: ...

    def login(self) -> str | None: ...


class WebSocketClient(Protocol):
    def connect(self, access_token: str) -> None: ...

    def subscribe(self, symbols: Sequence[str]) -> None: ...

    def run_forever(self, on_tick: Callable[[Mapping[str, Any]], None]) -> None: ...

    def close(self) -> None: ...


class RetryableIngestionError(RuntimeError):
    pass


class ProviderResponseError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        provider_code: str | None = None,
        http_status: int | None = None,
        action: str | None = None,
    ) -> None:
        super().__init__(message)
        self.provider_code = provider_code
        self.http_status = http_status
        self.action = action or map_provider_error(provider_code, http_status)


class RetryManager:
    def __init__(
        self,
        backoff_seconds: Sequence[float] = (1.0, 2.0, 5.0, 10.0, 30.0),
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if not backoff_seconds:
            raise ValueError("backoff_seconds must not be empty")
        self._backoff = tuple(float(x) for x in backoff_seconds)
        self._sleep = sleep_fn

    def run(self, operation: Callable[[], Any]) -> Any:
        last_error: Exception | None = None
        for attempt in range(len(self._backoff) + 1):
            try:
                return operation()
            except RetryableIngestionError as exc:
                last_error = exc
                if attempt >= len(self._backoff):
                    break
                self._sleep(self._backoff[attempt])
        if last_error is not None:
            raise last_error
        raise RuntimeError("retry manager reached impossible state")


class AuthManager:
    def __init__(self, client: AuthClient, initial_access_token: str = "") -> None:
        self._client = client
        self._access_token = initial_access_token.strip()

    @property
    def access_token(self) -> str:
        return self._access_token

    def invalidate(self) -> None:
        self._access_token = ""

    def ensure_valid_token(self) -> str:
        if self._access_token and self._client.validate_access_token(self._access_token):
            return self._access_token

        refreshed = (self._client.refresh_access_token() or "").strip()
        if refreshed and self._client.validate_access_token(refreshed):
            self._access_token = refreshed
            return refreshed

        relogin = (self._client.login() or "").strip()
        if relogin and self._client.validate_access_token(relogin):
            self._access_token = relogin
            return relogin

        raise RuntimeError("unable to acquire valid Fyers access token")


class LiveFyersConnector:
    """
    Concrete connector for REST snapshots used by Layer 1 fetchers.
    """

    def __init__(
        self,
        settings: FyersConnectorSettings,
        auth_manager: AuthManager,
        session: requests.Session | None = None,
        retry_manager: RetryManager | None = None,
    ) -> None:
        self._settings = settings
        self._auth = auth_manager
        self._session = session or requests.Session()
        self._retry = retry_manager or RetryManager(settings.retry_backoff_seconds)

    def get_quote(self, symbol: str) -> Mapping[str, Any]:
        payload = self._get("/data/quotes", params={"symbols": symbol})
        if isinstance(payload, Mapping):
            entries = payload.get("d")
            if isinstance(entries, list) and entries:
                first = entries[0]
                if isinstance(first, Mapping):
                    values = first.get("v")
                    if isinstance(values, Mapping):
                        normalized = dict(values)
                        normalized.setdefault("symbol", str(first.get("n", symbol)))
                        if "tt" in normalized and "timestamp" not in normalized:
                            normalized["timestamp"] = normalized["tt"]
                        if "lp" in normalized and "ltp" not in normalized:
                            normalized["ltp"] = normalized["lp"]
                        return normalized
        return payload

    def get_option_chain(self, index: str) -> Mapping[str, Any]:
        return self._get("/data/option-chain", params={"index": index})

    def get_vix(self) -> Mapping[str, Any]:
        return self._get("/data/vix")

    def get_futures(self, index: str) -> Mapping[str, Any]:
        return self._get("/data/futures", params={"index": index})

    def get_history(self, symbol: str, resolution: str, count: int) -> Sequence[Mapping[str, Any]]:
        payload = self._get(
            "/data/history",
            params={
                "symbol": symbol,
                "resolution": resolution,
                "count": max(1, int(count)),
            },
        )
        candles = payload.get("candles", [])
        if isinstance(candles, list):
            return candles
        return []

    def _get(self, path: str, params: Mapping[str, Any] | None = None) -> Mapping[str, Any]:
        def _request_once() -> Mapping[str, Any]:
            token = self._auth.ensure_valid_token()
            headers = {
                "Authorization": f"{self._settings.client_id}:{token}",
                "Content-Type": "application/json",
                "version": "3",
            }
            try:
                response = self._session.request(
                    method="GET",
                    url=f"{self._settings.rest_base_url.rstrip('/')}{path}",
                    params=dict(params or {}),
                    headers=headers,
                    timeout=self._settings.request_timeout_seconds,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                raise RetryableIngestionError(str(exc)) from exc

            try:
                body = response.json() if response.content else {}
            except Exception:
                body = {}
            status = int(getattr(response, "status_code", 0) or 0)
            provider_code = str(body.get("code", "")) if isinstance(body, Mapping) else ""
            if status >= 400:
                action = map_provider_error(provider_code, status)
                if action == ACTION_SKIP:
                    return {}
                if action == ACTION_REFRESH_TOKEN:
                    self._auth.invalidate()
                    raise RetryableIngestionError("auth token requires refresh")
                if action == ACTION_RETRY:
                    raise RetryableIngestionError(f"provider retryable error ({status})")
                raise ProviderResponseError(
                    f"provider request failed ({status})",
                    provider_code=provider_code,
                    http_status=status,
                    action=action,
                )

            if isinstance(body, Mapping):
                if body.get("s") == "error":
                    action = map_provider_error(str(body.get("code", "")), status or None)
                    if action == ACTION_SKIP:
                        return {}
                    if action in {ACTION_RETRY, ACTION_REFRESH_TOKEN}:
                        if action == ACTION_REFRESH_TOKEN:
                            self._auth.invalidate()
                        raise RetryableIngestionError(str(body.get("message", "provider error")))
                    raise ProviderResponseError(
                        str(body.get("message", "provider error")),
                        provider_code=str(body.get("code", "")),
                        http_status=status or None,
                        action=action,
                    )
                data = body.get("data")
                if isinstance(data, Mapping):
                    return data
                return body

            return {}

        return self._retry.run(_request_once)


class TickNormalizer:
    SOURCE = "FYERS"

    @staticmethod
    def normalize(raw: Mapping[str, Any]) -> dict[str, Any]:
        symbol = str(raw.get("symbol") or raw.get("ticker") or "")
        if not symbol:
            raise ValueError("tick symbol missing")
        ltp = float(raw.get("ltp", raw.get("last_price", 0.0)))
        if ltp <= 0:
            raise ValueError("tick ltp must be positive")
        timestamp = _parse_timestamp(raw.get("timestamp", raw.get("ts", raw.get("t"))))
        return {
            "timestamp": timestamp.isoformat(),
            "symbol": symbol,
            "ltp": ltp,
            "volume": int(raw.get("volume", raw.get("vol", 0))),
            "bid": float(raw.get("bid", raw.get("bid_price", ltp))),
            "ask": float(raw.get("ask", raw.get("ask_price", ltp))),
            "source": TickNormalizer.SOURCE,
        }


class TickPublisher:
    def __init__(self, producer: MessageProducer, topic: str = "market.nifty50.ticks") -> None:
        self._producer = producer
        self._topic = topic

    def publish(self, tick: Mapping[str, Any]) -> None:
        symbol = str(tick.get("symbol", ""))
        if not symbol:
            raise ValueError("tick symbol is required")
        self._producer.publish(topic=self._topic, key=symbol, value=dict(tick))


class HeartbeatPublisher:
    def __init__(self, producer: MessageProducer, topic: str = "system.heartbeat") -> None:
        self._producer = producer
        self._topic = topic

    def publish(self, service: str = "fyers_connector", now: datetime | None = None) -> None:
        ts = now or datetime.now(timezone.utc)
        payload = {
            "service": service,
            "status": "alive",
            "timestamp": ts.isoformat(),
        }
        self._producer.publish(topic=self._topic, key=service, value=payload)


class SelfHealingFyersIngestionEngine:
    def __init__(
        self,
        auth_manager: AuthManager,
        websocket_client: WebSocketClient,
        tick_publisher: TickPublisher,
        heartbeat_publisher: HeartbeatPublisher,
        watchlist: Sequence[str],
        tick_normalizer: TickNormalizer | None = None,
        retry_manager: RetryManager | None = None,
        heartbeat_interval_seconds: int = 5,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._auth_manager = auth_manager
        self._websocket_client = websocket_client
        self._tick_publisher = tick_publisher
        self._heartbeat_publisher = heartbeat_publisher
        self._watchlist = tuple(watchlist)
        self._tick_normalizer = tick_normalizer or TickNormalizer()
        self._retry_manager = retry_manager or RetryManager()
        self._heartbeat_interval_seconds = max(1, heartbeat_interval_seconds)
        self._monotonic = monotonic
        self._last_heartbeat_monotonic = 0.0

    def _on_tick(self, raw_tick: Mapping[str, Any]) -> None:
        normalized = self._tick_normalizer.normalize(raw_tick)
        self._tick_publisher.publish(normalized)
        self._emit_heartbeat_if_due()

    def _emit_heartbeat_if_due(self) -> None:
        now = self._monotonic()
        if self._last_heartbeat_monotonic == 0 or (
            now - self._last_heartbeat_monotonic >= self._heartbeat_interval_seconds
        ):
            self._heartbeat_publisher.publish()
            self._last_heartbeat_monotonic = now

    def connect_and_stream(self) -> None:
        token = self._auth_manager.ensure_valid_token()
        self._websocket_client.connect(token)
        self._websocket_client.subscribe(self._watchlist)
        self._websocket_client.run_forever(on_tick=self._on_tick)

    def run(self) -> None:
        while True:
            try:
                self._retry_manager.run(self.connect_and_stream)
            finally:
                try:
                    self._websocket_client.close()
                except Exception:
                    pass
