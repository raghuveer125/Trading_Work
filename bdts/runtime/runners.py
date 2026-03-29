from __future__ import annotations

import os
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from scripts.continuous_watchlist_ingestion import run_continuous_ingestion
from scripts.replay_ingestion import run_replay_ingestion

from bdts.runtime.mode import current_run_mode
from bdts.runtime.pipeline_workers import (
    run_capital_worker,
    run_candle_worker,
    run_compliance_worker,
    run_execution_worker,
    run_lifecycle_worker,
    run_observability_worker,
    run_oms_worker,
    run_performance_worker,
    run_recovery_worker,
    run_reconciliation_worker,
    run_risk_worker,
    run_strategy_worker,
    run_support_worker,
    run_validation_worker,
)


@dataclass(frozen=True)
class BackgroundRunnerSpec:
    name: str
    target: Callable[[Callable[[], bool]], Any]
    enabled: bool = True


def default_runner_specs() -> tuple[BackgroundRunnerSpec, ...]:
    auto_runner_enabled = os.environ.get("BDTS_AUTO_START_INGESTION", "1").strip().lower() not in {"0", "false", "no"}
    if not auto_runner_enabled:
        return ()
    run_mode = current_run_mode()
    if run_mode == "REPLAY":
        return (
            BackgroundRunnerSpec(
                name="replay_ingestion",
                target=lambda stop_requested: run_replay_ingestion(
                    run_mode="REPLAY",
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer2_validation",
                target=lambda stop_requested: run_validation_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer4a_candles",
                target=lambda stop_requested: run_candle_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer5_strategy",
                target=lambda stop_requested: run_strategy_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer6_lifecycle",
                target=lambda stop_requested: run_lifecycle_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer7_capital",
                target=lambda stop_requested: run_capital_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer8_risk",
                target=lambda stop_requested: run_risk_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer10_oms",
                target=lambda stop_requested: run_oms_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer11_reconciliation",
                target=lambda stop_requested: run_reconciliation_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer12_execution",
                target=lambda stop_requested: run_execution_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer13_support",
                target=lambda stop_requested: run_support_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer14_recovery",
                target=lambda stop_requested: run_recovery_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer16_compliance",
                target=lambda stop_requested: run_compliance_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer17_observability",
                target=lambda stop_requested: run_observability_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer18_performance",
                target=lambda stop_requested: run_performance_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
        )
    if run_mode == "SIMULATION":
        return (
            BackgroundRunnerSpec(
                name="simulation_ingestion",
                target=lambda stop_requested: run_replay_ingestion(
                    run_mode="SIMULATION",
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer2_validation",
                target=lambda stop_requested: run_validation_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer4a_candles",
                target=lambda stop_requested: run_candle_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer5_strategy",
                target=lambda stop_requested: run_strategy_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer6_lifecycle",
                target=lambda stop_requested: run_lifecycle_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer7_capital",
                target=lambda stop_requested: run_capital_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer8_risk",
                target=lambda stop_requested: run_risk_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer10_oms",
                target=lambda stop_requested: run_oms_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer11_reconciliation",
                target=lambda stop_requested: run_reconciliation_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer12_execution",
                target=lambda stop_requested: run_execution_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer13_support",
                target=lambda stop_requested: run_support_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer14_recovery",
                target=lambda stop_requested: run_recovery_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer16_compliance",
                target=lambda stop_requested: run_compliance_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer17_observability",
                target=lambda stop_requested: run_observability_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
            BackgroundRunnerSpec(
                name="layer18_performance",
                target=lambda stop_requested: run_performance_worker(
                    stop_requested=stop_requested,
                    emit_output=False,
                ),
            ),
        )
    return (
        BackgroundRunnerSpec(
            name="watchlist_ingestion",
            target=lambda stop_requested: run_continuous_ingestion(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer2_validation",
            target=lambda stop_requested: run_validation_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer4a_candles",
            target=lambda stop_requested: run_candle_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer5_strategy",
            target=lambda stop_requested: run_strategy_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer6_lifecycle",
            target=lambda stop_requested: run_lifecycle_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer7_capital",
            target=lambda stop_requested: run_capital_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer8_risk",
            target=lambda stop_requested: run_risk_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer10_oms",
            target=lambda stop_requested: run_oms_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer11_reconciliation",
            target=lambda stop_requested: run_reconciliation_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer12_execution",
            target=lambda stop_requested: run_execution_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer13_support",
            target=lambda stop_requested: run_support_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer14_recovery",
            target=lambda stop_requested: run_recovery_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer16_compliance",
            target=lambda stop_requested: run_compliance_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer17_observability",
            target=lambda stop_requested: run_observability_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
        BackgroundRunnerSpec(
            name="layer18_performance",
            target=lambda stop_requested: run_performance_worker(
                stop_requested=stop_requested,
                emit_output=False,
            ),
        ),
    )


class BackgroundRunnerManager:
    def __init__(self, specs: Sequence[BackgroundRunnerSpec]) -> None:
        self._specs = tuple(specs)
        self._stop_event = threading.Event()
        self._threads: dict[str, threading.Thread] = {}

    def start_all(self) -> tuple[str, ...]:
        started: list[str] = []
        for spec in self._specs:
            if not spec.enabled or spec.name in self._threads:
                continue
            thread = threading.Thread(
                target=lambda s=spec: s.target(self._stop_event.is_set),
                name=f"bdts-{spec.name}",
                daemon=True,
            )
            self._threads[spec.name] = thread
            thread.start()
            started.append(spec.name)
        return tuple(started)

    def stop_all(self) -> None:
        self._stop_event.set()

    def status_snapshot(self) -> dict[str, bool]:
        return {
            spec.name: (
                self._threads.get(spec.name).is_alive() if self._threads.get(spec.name) is not None else False
            )
            for spec in self._specs
            if spec.enabled
        }
