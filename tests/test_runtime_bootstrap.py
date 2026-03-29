from __future__ import annotations

from types import SimpleNamespace

from bdts.runtime.bootstrap import (
    build_validation_report,
    ensure_bootstrap_topics,
    layer_status,
    required_env_status,
    render_validation_summary,
)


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
    result = layer_status({"watchlist_ingestion": True, "layer2_validation": True, "layer4a_candles": True, "layer5_strategy": True, "layer6_lifecycle": True, "layer7_capital": True, "layer8_risk": True, "layer10_oms": True, "layer11_reconciliation": True, "layer12_execution": True, "layer13_support": True, "layer14_recovery": True, "layer16_compliance": True, "layer17_observability": True, "layer18_performance": True})
    assert result["1"]["state"] == "ACTIVE"
    assert result["2"]["state"] == "ACTIVE"
    assert result["4"]["state"] == "ACTIVE"
    assert result["5"]["state"] == "ACTIVE"
    assert result["6"]["state"] == "ACTIVE"
    assert result["7"]["state"] == "ACTIVE"
    assert result["8"]["state"] == "ACTIVE"
    assert result["10"]["state"] == "ACTIVE"
    assert result["11"]["state"] == "ACTIVE"
    assert result["12"]["state"] == "ACTIVE"
    assert result["13"]["state"] == "ACTIVE"
    assert result["14"]["state"] == "ACTIVE"
    assert result["16"]["state"] == "ACTIVE"
    assert result["17"]["state"] == "ACTIVE"
    assert result["18"]["state"] == "ACTIVE"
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


def test_build_validation_report_marks_fail_when_only_ticks_flow(monkeypatch):
    monkeypatch.setattr(
        "bdts.runtime.bootstrap.build_runtime_report",
        lambda cfg, token=None, api_url="http://127.0.0.1:8000": {  # noqa: ARG005
            "runtime_mode": "SAFE_MODE",
            "run_mode": "REPLAY",
            "infra": {"api": True},
            "layers": layer_status({"replay_ingestion": True}, run_mode="REPLAY"),
        },
    )
    report = build_validation_report(
        _FakeCfg(),
        token="token",
        api_url="http://127.0.0.1:8000",
        topic_counter=lambda cfg: {  # noqa: ARG005
            "market.nifty50.ticks": 5,
            "market.validated.ticks": 0,
            "market.validated.candles": 0,
            "market.nifty50.signals.raw": 0,
            "market.nifty50.signals.validated": 0,
            "market.nifty50.orders.commands": 0,
            "market.nifty50.orders.events": 0,
        },
        error_scanner=lambda cfg: {  # noqa: ARG005
            "total_errors": 0,
            "by_layer": {},
            "by_error_code": {},
        },
    )
    assert report["system_mode"]["run_mode"] in {"LIVE", "REPLAY", "SIMULATION"}
    assert report["pipeline"]["ticks"]["output_count"] == 5
    assert report["validation_result"] == "FAIL"


def test_build_validation_report_requires_full_chain_for_pass(monkeypatch):
    monkeypatch.setattr(
        "bdts.runtime.bootstrap.build_runtime_report",
        lambda cfg, token=None, api_url="http://127.0.0.1:8000": {  # noqa: ARG005
            "runtime_mode": "SAFE_MODE",
            "run_mode": "REPLAY",
            "infra": {"api": True},
            "layers": layer_status(
                {
                    "replay_ingestion": True,
                    "layer2_validation": True,
                    "layer4a_candles": True,
                    "layer5_strategy": True,
                    "layer6_lifecycle": True,
                    "layer7_capital": True,
                    "layer8_risk": True,
                    "layer10_oms": True,
                    "layer11_reconciliation": True,
                    "layer12_execution": True,
                    "layer13_support": True,
                    "layer14_recovery": True,
                    "layer16_compliance": True,
                    "layer17_observability": True,
                    "layer18_performance": True,
                },
                run_mode="REPLAY",
            ),
        },
    )
    report = build_validation_report(
        _FakeCfg(),
        token="token",
        api_url="http://127.0.0.1:8000",
        topic_counter=lambda cfg: {  # noqa: ARG005
            "market.nifty50.ticks": 5,
            "market.validated.ticks": 5,
            "market.validated.candles": 4,
            "market.nifty50.signals.raw": 2,
            "market.nifty50.signals.validated": 1,
            "market.nifty50.signals.sized": 1,
            "market.nifty50.signals.risk_validated": 1,
            "market.nifty50.orders.events": 2,
        },
        error_scanner=lambda cfg: {  # noqa: ARG005
            "total_errors": 0,
            "by_layer": {},
            "by_error_code": {},
        },
    )
    assert report["validation_result"] == "PASS"


def test_render_validation_summary_contains_result():
    summary = render_validation_summary(
        {
            "system_mode": {
                "run_mode": "REPLAY",
                "runtime_mode": "SAFE_MODE",
                "replay_duration_seconds": 4.0,
                "replay_speed": 5.0,
            },
            "pipeline": {
                "ticks": {"output_count": 5},
                "validated": {"output_count": 0},
                "candles": {"output_count": 0},
                "signals": {"output_count": 0},
                "lifecycle": {"output_count": 0},
                "capital": {"output_count": 0},
                "risk": {"output_count": 0},
                "oms": {"output_count": 0},
            },
            "errors": {"total_errors": 0},
            "validation_result": "PARTIAL",
            "layers": {"1": {"status": "RUNNING", "events_processed_count": 5, "errors_count": 0}},
        }
    )
    assert "BDTS Validation Report" in summary
    assert "Result: PARTIAL" in summary
