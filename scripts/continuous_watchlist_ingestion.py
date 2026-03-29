#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, time as dt_time
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.core import ConfigService
from scripts.live_watchlist_ingestion import run_watchlist_ingestion


@dataclass(frozen=True)
class MarketWindow:
    timezone: str
    start: dt_time
    end: dt_time
    weekdays: tuple[int, ...] = (0, 1, 2, 3, 4)


def default_market_window(timezone_name: str = "Asia/Kolkata") -> MarketWindow:
    return MarketWindow(
        timezone=timezone_name,
        start=dt_time(hour=9, minute=15),
        end=dt_time(hour=15, minute=30),
    )


def is_market_open(now: datetime, window: MarketWindow) -> bool:
    local_now = now.astimezone(ZoneInfo(window.timezone))
    if local_now.weekday() not in window.weekdays:
        return False
    local_time = local_now.time()
    return window.start <= local_time <= window.end


def run_continuous_ingestion(
    *,
    limit: int | None = None,
    poll_interval_seconds: float = 30.0,
    idle_sleep_seconds: float = 60.0,
    timeout_seconds: float = 10.0,
    max_cycles: int | None = None,
    now_fn: Callable[[], datetime] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = True,
) -> dict[str, object]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")

    cfg = ConfigService.load()
    window = default_market_window(cfg.timezone)
    now_fn = now_fn or (lambda: datetime.now(ZoneInfo("UTC")))
    sleep_fn = sleep_fn or time.sleep
    stop_requested = stop_requested or (lambda: False)

    cycles = 0
    published_cycles = 0
    idle_cycles = 0
    last_result: dict[str, object] | None = None

    while True:
        if stop_requested():
            return {
                "ok": True,
                "stopped": True,
                "cycles": cycles,
                "published_cycles": published_cycles,
                "idle_cycles": idle_cycles,
                "last_result": last_result,
            }
        now = now_fn()
        cycles += 1
        if is_market_open(now, window):
            last_result = run_watchlist_ingestion(limit=limit, timeout_seconds=timeout_seconds)
            published_cycles += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "mode": "publish",
                            "timestamp": now.isoformat(),
                            "published_count": last_result.get("count", 0),
                        }
                    )
                )
            sleep_fn(poll_interval_seconds)
        else:
            idle_cycles += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "mode": "idle",
                            "timestamp": now.isoformat(),
                            "reason": "outside_market_hours",
                            "timezone": window.timezone,
                            "market_start": window.start.isoformat(timespec="minutes"),
                            "market_end": window.end.isoformat(timespec="minutes"),
                        }
                    )
                )
            sleep_fn(idle_sleep_seconds)

        if max_cycles is not None and cycles >= max_cycles:
            return {
                "ok": True,
                "cycles": cycles,
                "published_cycles": published_cycles,
                "idle_cycles": idle_cycles,
                "last_result": last_result,
            }


def main() -> int:
    parser = argparse.ArgumentParser(description="Continuously publish DB-backed watchlist quotes during market hours")
    parser.add_argument("--limit", type=int, default=0, help="Limit watchlist symbols per cycle")
    parser.add_argument("--poll-interval", type=float, default=30.0, help="Seconds between active publish cycles")
    parser.add_argument("--idle-sleep", type=float, default=60.0, help="Seconds to sleep outside market hours")
    parser.add_argument("--timeout", type=float, default=10.0, help="Kafka consume timeout per cycle")
    parser.add_argument("--cycles", type=int, default=0, help="Run a fixed number of cycles for testing")
    args = parser.parse_args()

    try:
        result = run_continuous_ingestion(
            limit=args.limit or None,
            poll_interval_seconds=args.poll_interval,
            idle_sleep_seconds=args.idle_sleep,
            timeout_seconds=args.timeout,
            max_cycles=args.cycles or None,
        )
    except KeyboardInterrupt:
        print(json.dumps({"ok": True, "stopped": True, "reason": "keyboard_interrupt"}))
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
