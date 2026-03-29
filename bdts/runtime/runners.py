from __future__ import annotations

import os
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from scripts.continuous_watchlist_ingestion import run_continuous_ingestion


@dataclass(frozen=True)
class BackgroundRunnerSpec:
    name: str
    target: Callable[[Callable[[], bool]], Any]
    enabled: bool = True


def default_runner_specs() -> tuple[BackgroundRunnerSpec, ...]:
    auto_runner_enabled = os.environ.get("BDTS_AUTO_START_INGESTION", "1").strip().lower() not in {"0", "false", "no"}
    return (
        BackgroundRunnerSpec(
            name="watchlist_ingestion",
            enabled=auto_runner_enabled,
            target=lambda stop_requested: run_continuous_ingestion(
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
