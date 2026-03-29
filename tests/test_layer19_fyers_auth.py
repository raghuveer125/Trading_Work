"""
Layer 19 tests — Fyers auth lifecycle contract.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bdts.auth import FyersAuthPublisher, FyersAuthService, InMemoryTokenStore
from bdts.kafka import InMemoryProducer


class _FakeAuthClient:
    def __init__(
        self,
        *,
        valid_tokens: set[str] | None = None,
        refresh_result: tuple[str, str | None, datetime] | None = None,
        login_result: tuple[str, str | None, datetime] | None = None,
    ) -> None:
        self.valid_tokens = valid_tokens or set()
        self.refresh_result = refresh_result
        self.login_result = login_result
        self.refresh_calls = 0
        self.login_calls = 0

    def validate_token(self, access_token: str) -> bool:
        return access_token in self.valid_tokens

    def refresh_token(self, refresh_token: str | None):
        _ = refresh_token
        self.refresh_calls += 1
        return self.refresh_result

    def login(self):
        self.login_calls += 1
        return self.login_result


def test_valid_token_market_data_access_succeeds():
    now = datetime(2026, 3, 29, 9, 0, tzinfo=timezone.utc)
    store = InMemoryTokenStore()
    store.write(
        {
            "access_token": "valid",
            "refresh_token": "r1",
            "expires_at": (now + timedelta(hours=2)).isoformat(),
        },
        ttl_seconds=3600,
    )
    svc = FyersAuthService(
        auth_client=_FakeAuthClient(valid_tokens={"valid"}),
        token_store=store,
    )
    out = svc.ensure_market_data_access(now=now)
    assert out["ok"] is True
    assert out["action"] == "VALID"
    assert out["halt_trading"] is False


def test_expired_token_auto_refresh_and_retry():
    now = datetime(2026, 3, 29, 9, 0, tzinfo=timezone.utc)
    refresh_exp = now + timedelta(hours=8)
    store = InMemoryTokenStore()
    store.write(
        {
            "access_token": "old",
            "refresh_token": "r1",
            "expires_at": (now + timedelta(minutes=10)).isoformat(),
        },
        ttl_seconds=3600,
    )
    client = _FakeAuthClient(
        valid_tokens={"new"},
        refresh_result=("new", "r2", refresh_exp),
    )
    svc = FyersAuthService(auth_client=client, token_store=store)
    out = svc.ensure_market_data_access(now=now)
    assert out["ok"] is True
    assert out["action"] == "REFRESHED"
    assert client.refresh_calls == 1
    saved = store.read()
    assert saved is not None
    assert saved["access_token"] == "new"


def test_invalid_token_halts_trading_and_alerts():
    now = datetime(2026, 3, 29, 9, 0, tzinfo=timezone.utc)
    store = InMemoryTokenStore()
    store.write(
        {
            "access_token": "bad",
            "refresh_token": "r1",
            "expires_at": (now + timedelta(minutes=5)).isoformat(),
        },
        ttl_seconds=3600,
    )
    client = _FakeAuthClient(valid_tokens=set(), refresh_result=None, login_result=None)
    svc = FyersAuthService(auth_client=client, token_store=store)
    out = svc.ensure_market_data_access(now=now)
    assert out["ok"] is False
    assert out["action"] == "HALT"
    assert out["halt_trading"] is True
    assert out["alert"]["reason_code"] == "INVALID_TOKEN"


def test_token_stored_in_store_not_file_system():
    now = datetime(2026, 3, 29, 9, 0, tzinfo=timezone.utc)
    store = InMemoryTokenStore()
    client = _FakeAuthClient(
        valid_tokens={"logged_in"},
        refresh_result=None,
        login_result=("logged_in", "r2", now + timedelta(hours=8)),
    )
    svc = FyersAuthService(auth_client=client, token_store=store)
    out = svc.ensure_market_data_access(now=now)
    assert out["ok"] is True
    data = store.read()
    assert data is not None
    assert data["access_token"] == "logged_in"
    assert "expires_at" in data


def test_pre_market_auto_login_trigger_0850_ist():
    # 08:50 IST == 03:20 UTC
    svc = FyersAuthService(auth_client=_FakeAuthClient(), token_store=InMemoryTokenStore())
    t = datetime(2026, 3, 30, 3, 20, tzinfo=timezone.utc)
    assert svc.should_trigger_pre_market_login(now=t) is True
    # Same day second call should not retrigger.
    assert svc.should_trigger_pre_market_login(now=t + timedelta(seconds=30)) is False


def test_health_endpoint_contract():
    now = datetime(2026, 3, 29, 9, 0, tzinfo=timezone.utc)
    store = InMemoryTokenStore()
    store.write(
        {
            "access_token": "valid",
            "refresh_token": "r1",
            "expires_at": (now + timedelta(hours=2)).isoformat(),
        },
        ttl_seconds=3600,
    )
    svc = FyersAuthService(auth_client=_FakeAuthClient(valid_tokens={"valid"}), token_store=store)
    health = svc.health(now=now)
    assert health["status"] == "healthy"
    assert health["endpoint"] == "/health/auth"


def test_auth_publisher_topics():
    producer = InMemoryProducer()
    pub = FyersAuthPublisher(producer)
    pub.publish_auth_event({"ok": True, "action": "VALID"})
    pub.publish_health({"service": "fyers_auth", "status": "healthy"})
    pub.publish_halt("INVALID_TOKEN", "2026-03-29T09:00:00+00:00")
    topics = [r.topic for r in producer.records]
    assert "system.auth.events" in topics
    assert "system.auth.health" in topics
