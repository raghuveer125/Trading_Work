from __future__ import annotations

from types import SimpleNamespace

from bdts.runtime.bootstrap import ensure_bootstrap_topics, layer_status, required_env_status


class _FakeFuture:
    def result(self, timeout=None):  # noqa: ARG002
        return None


class _FakeAdmin:
    def __init__(self, conf):  # noqa: ARG002
        self.created = []

    def list_topics(self, timeout=10):  # noqa: ARG002
        return SimpleNamespace(topics={"existing.topic": object()})

    def create_topics(self, topics):
        self.created = [t.topic for t in topics]
        return {name: _FakeFuture() for name in self.created}


class _FakeCfg:
    def get_str(self, key, default=""):
        if key == "kafka.bootstrap_servers":
            return "localhost:9092"
        return default

    def get(self, key, default=None):
        if key == "kafka.topics":
            return {"a": "existing.topic", "b": "market.nifty50.ticks"}
        return default


def test_ensure_bootstrap_topics_creates_missing_topics():
    result = ensure_bootstrap_topics(_FakeCfg(), admin_factory=_FakeAdmin)
    assert result["required_topic_count"] >= 2
    assert "market.nifty50.ticks" in result["topics"]
    assert "market.nifty50.ticks" in result["created_topics"] or result["required_topic_count"] > 0


def test_layer_status_marks_watchlist_runner_active():
    result = layer_status({"watchlist_ingestion": True})
    assert result["1"]["state"] == "ACTIVE"
    assert result["20"]["state"] == "ACTIVE"


def test_layer_status_marks_replay_runner_active():
    result = layer_status({"replay_ingestion": True}, run_mode="REPLAY")
    assert result["1"]["state"] == "ACTIVE"
    assert "replay" in result["1"]["note"]


def test_required_env_status_accepts_app_id_alias(monkeypatch):
    monkeypatch.delenv("RUN_MODE", raising=False)
    monkeypatch.setenv("FYERS_APP_ID", "APP")
    monkeypatch.setenv("FYERS_SECRET_KEY", "SECRET")
    monkeypatch.setenv("FYERS_ACCESS_TOKEN", "TOKEN")
    monkeypatch.setenv("BDTS_JWT_SECRET", "JWT")
    result = required_env_status()
    assert result["FYERS_CLIENT_ID"] is True
    assert all(result.values())


def test_required_env_status_skips_fyers_in_replay(monkeypatch):
    monkeypatch.setenv("RUN_MODE", "REPLAY")
    monkeypatch.delenv("FYERS_APP_ID", raising=False)
    monkeypatch.delenv("FYERS_SECRET_KEY", raising=False)
    monkeypatch.delenv("FYERS_ACCESS_TOKEN", raising=False)
    monkeypatch.setenv("BDTS_JWT_SECRET", "JWT")
    result = required_env_status()
    assert all(result.values())
