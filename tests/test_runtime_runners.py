from __future__ import annotations

from bdts.runtime.runners import default_runner_specs


def test_default_runner_specs_uses_live_watchlist_by_default(monkeypatch):
    monkeypatch.delenv("RUN_MODE", raising=False)
    monkeypatch.delenv("BDTS_AUTO_START_INGESTION", raising=False)
    specs = default_runner_specs()
    assert [spec.name for spec in specs] == ["watchlist_ingestion", "layer2_validation", "layer4a_candles", "layer5_strategy", "layer6_lifecycle", "layer7_capital", "layer8_risk", "layer10_oms", "layer11_reconciliation", "layer12_execution", "layer13_support", "layer14_recovery", "layer16_compliance", "layer17_observability", "layer18_performance"]


def test_default_runner_specs_uses_replay_runner(monkeypatch):
    monkeypatch.setenv("RUN_MODE", "REPLAY")
    specs = default_runner_specs()
    assert [spec.name for spec in specs] == ["replay_ingestion", "layer2_validation", "layer4a_candles", "layer5_strategy", "layer6_lifecycle", "layer7_capital", "layer8_risk", "layer10_oms", "layer11_reconciliation", "layer12_execution", "layer13_support", "layer14_recovery", "layer16_compliance", "layer17_observability", "layer18_performance"]


def test_default_runner_specs_uses_simulation_runner(monkeypatch):
    monkeypatch.setenv("RUN_MODE", "SIMULATION")
    specs = default_runner_specs()
    assert [spec.name for spec in specs] == ["simulation_ingestion", "layer2_validation", "layer4a_candles", "layer5_strategy", "layer6_lifecycle", "layer7_capital", "layer8_risk", "layer10_oms", "layer11_reconciliation", "layer12_execution", "layer13_support", "layer14_recovery", "layer16_compliance", "layer17_observability", "layer18_performance"]


def test_default_runner_specs_can_be_disabled(monkeypatch):
    monkeypatch.setenv("BDTS_AUTO_START_INGESTION", "0")
    specs = default_runner_specs()
    assert specs == ()
