"""
Layer 20 tests — API Gateway + Frontend backend contract.
"""
from __future__ import annotations

import base64
import json
from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient
import pytest

from bdts.api import create_app
from bdts.auth import FyersAuthService, InMemoryTokenStore
from bdts.security import JWTService, SecurityLayer


@pytest.fixture(autouse=True)
def _jwt_secret(monkeypatch):
    monkeypatch.setenv("BDTS_JWT_SECRET", "layer20_test_secret_abcdefghijklmnopqrstuvwxyz")


class _FakeAuthClient:
    def validate_token(self, access_token: str) -> bool:
        return access_token == "valid_access"

    def refresh_token(self, refresh_token: str | None):
        _ = refresh_token
        return None

    def login(self):
        return None


def _make_client(rate_limit_per_minute: int = 120) -> tuple[TestClient, JWTService]:
    jwt = JWTService()
    sec = SecurityLayer(
        {
            "trust_boundaries": {"external_enforce_ip_whitelist": False},
            "rate_limit_per_minute": rate_limit_per_minute,
            "rbac": {
                "ADMIN": ["*"],
                "OPERATOR": ["LIFECYCLE_CONTROL", "VIEW_DASHBOARD", "VIEW_METRICS"],
                "READ_ONLY": ["VIEW_DASHBOARD", "VIEW_METRICS", "VIEW_AUDIT"],
            },
        },
        jwt_service=jwt,
    )
    store = InMemoryTokenStore()
    now = datetime.now(timezone.utc)
    store.write(
        {
            "access_token": "valid_access",
            "refresh_token": "",
            "expires_at": (now + timedelta(hours=1)).isoformat(),
        },
        ttl_seconds=3600,
    )
    auth = FyersAuthService(auth_client=_FakeAuthClient(), token_store=store)
    app = create_app(security_layer=sec, auth_service=auth)
    return TestClient(app), jwt


def test_health_endpoints():
    client, _ = _make_client()
    h = client.get("/health")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"

    a = client.get("/health/auth")
    assert a.status_code == 200
    assert a.json()["endpoint"] == "/health/auth"


def test_app_startup_auto_starts_ingestion_runner(monkeypatch):
    called = {"count": 0}

    class _FakeRunnerManager:
        def __init__(self, specs):  # noqa: ARG002
            pass

        def start_all(self):
            called["count"] += 1
            return ("watchlist_ingestion",)

        def status_snapshot(self):
            return {"watchlist_ingestion": True}

        def stop_all(self):
            return None

    monkeypatch.setattr("bdts.api.app.BackgroundRunnerManager", _FakeRunnerManager)
    app = create_app()
    with TestClient(app) as client:
        res = client.get("/health")
        assert res.status_code == 200
    assert called["count"] == 1


def _make_unsigned_jwt(expiry: datetime) -> str:
    header = {"alg": "none", "typ": "JWT"}
    payload = {"exp": int(expiry.timestamp())}
    h = base64.urlsafe_b64encode(json.dumps(header).encode()).decode().rstrip("=")
    p = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{h}.{p}.x"


def test_default_auth_health_uses_env_fyers_token(monkeypatch):
    monkeypatch.delenv("RUN_MODE", raising=False)
    token = _make_unsigned_jwt(datetime.now(timezone.utc) + timedelta(minutes=15))
    monkeypatch.setenv("FYERS_ACCESS_TOKEN", token)
    app = create_app()
    client = TestClient(app)
    res = client.get("/health/auth")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "healthy"
    assert body["has_access_token"] is True


def test_default_auth_health_is_bypassed_in_replay(monkeypatch):
    monkeypatch.setenv("RUN_MODE", "REPLAY")
    monkeypatch.delenv("FYERS_ACCESS_TOKEN", raising=False)
    app = create_app()
    client = TestClient(app)
    res = client.get("/health/auth")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "healthy"
    assert body["reason"] == "BYPASSED_REPLAY"


def test_system_status_requires_jwt():
    client, _ = _make_client()
    r = client.get("/api/v1/system/status")
    assert r.status_code == 401


def test_control_pause_resume_with_operator_role():
    client, jwt = _make_client()
    token = jwt.issue("operator1", role="OPERATOR")
    headers = {"Authorization": f"Bearer {token}"}

    p = client.post("/api/v1/system/control/pause", json={"reason": "maintenance"}, headers=headers)
    assert p.status_code == 200
    assert p.json()["trading_paused"] is True

    s = client.get("/api/v1/system/status", headers=headers)
    assert s.status_code == 200
    assert s.json()["trading_paused"] is True
    assert "background_runners" in s.json()

    r = client.post("/api/v1/system/control/resume", json={"reason": "done"}, headers=headers)
    assert r.status_code == 200
    assert r.json()["trading_paused"] is False


def test_rate_limit_block():
    client, jwt = _make_client(rate_limit_per_minute=1)
    token = jwt.issue("viewer1", role="READ_ONLY")
    headers = {"Authorization": f"Bearer {token}"}
    first = client.get("/api/v1/system/status", headers=headers)
    second = client.get("/api/v1/system/status", headers=headers)
    assert first.status_code == 200
    assert second.status_code == 403


def test_websocket_live_stream_requires_token_and_supports_ping():
    client, jwt = _make_client()
    with client.websocket_connect("/ws/live") as bad:
        msg = bad.receive_json()
        assert msg["type"] == "error"

    token = jwt.issue("viewer1", role="READ_ONLY")
    with client.websocket_connect(f"/ws/live?token={token}") as ws:
        snap = ws.receive_json()
        assert snap["type"] == "snapshot"
        ws.send_text("ping")
        pong = ws.receive_json()
        assert pong["type"] == "pong"
