"""
Runtime entrypoint tests for `python -m bdts.main`.
"""
from __future__ import annotations

from fastapi import FastAPI

from bdts.main import build_runtime, main


def _set_required_env(monkeypatch) -> None:
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setenv("FYERS_APP_ID", "test_app_id")
    monkeypatch.setenv("FYERS_SECRET_KEY", "test_secret_key")
    monkeypatch.setenv("FYERS_REDIRECT_URI", "http://localhost/callback")
    monkeypatch.setenv("BDTS_JWT_SECRET", "test_jwt_secret_that_is_long_enough_32c")
    monkeypatch.setenv("REDIS_PASSWORD", "")


def test_build_runtime_returns_fastapi_and_uvicorn_cfg(monkeypatch):
    _set_required_env(monkeypatch)
    app, cfg = build_runtime()
    assert isinstance(app, FastAPI)
    assert cfg["host"] == "0.0.0.0"
    assert cfg["port"] == 8000
    assert cfg["log_level"] == "debug"


def test_main_calls_uvicorn_run(monkeypatch):
    _set_required_env(monkeypatch)
    captured = {}

    def _fake_run(app, **kwargs):
        captured["app"] = app
        captured["kwargs"] = kwargs

    monkeypatch.setattr("bdts.main.uvicorn.run", _fake_run)
    main()
    assert isinstance(captured["app"], FastAPI)
    assert captured["kwargs"]["host"] == "0.0.0.0"
    assert captured["kwargs"]["port"] == 8000


def test_build_runtime_allows_replay_without_fyers_secrets(monkeypatch):
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setenv("RUN_MODE", "REPLAY")
    monkeypatch.setenv("BDTS_JWT_SECRET", "test_jwt_secret_that_is_long_enough_32c")
    monkeypatch.delenv("FYERS_APP_ID", raising=False)
    monkeypatch.delenv("FYERS_SECRET_KEY", raising=False)
    monkeypatch.delenv("FYERS_REDIRECT_URI", raising=False)
    app, cfg = build_runtime()
    assert isinstance(app, FastAPI)
    assert cfg["port"] == 8000
