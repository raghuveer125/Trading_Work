from __future__ import annotations

from datetime import datetime, timezone

import scripts.continuous_watchlist_ingestion as runner


def test_is_market_open_true_during_ist_session():
    now = datetime.fromisoformat("2026-03-30T04:30:00+00:00")  # 10:00 IST Monday
    assert runner.is_market_open(now, runner.default_market_window("Asia/Kolkata")) is True


def test_is_market_open_false_on_weekend():
    now = datetime.fromisoformat("2026-03-29T04:30:00+00:00")  # Sunday 10:00 IST
    assert runner.is_market_open(now, runner.default_market_window("Asia/Kolkata")) is False


def test_run_continuous_ingestion_idles_outside_market_hours(monkeypatch):
    times = iter(
        [
            datetime.fromisoformat("2026-03-29T04:30:00+00:00"),  # Sunday 10:00 IST
        ]
    )
    sleeps: list[float] = []

    result = runner.run_continuous_ingestion(
        limit=2,
        poll_interval_seconds=1.0,
        idle_sleep_seconds=5.0,
        timeout_seconds=1.0,
        max_cycles=1,
        now_fn=lambda: next(times),
        sleep_fn=lambda seconds: sleeps.append(seconds),
    )

    assert result["cycles"] == 1
    assert result["published_cycles"] == 0
    assert result["idle_cycles"] == 1
    assert sleeps == [5.0]


def test_run_continuous_ingestion_publishes_during_market_hours(monkeypatch):
    times = iter(
        [
            datetime.fromisoformat("2026-03-30T04:30:00+00:00"),  # Monday 10:00 IST
        ]
    )
    sleeps: list[float] = []
    called: list[tuple[int | None, float]] = []

    monkeypatch.setattr(
        runner,
        "run_watchlist_ingestion",
        lambda limit=None, timeout_seconds=10.0: called.append((limit, timeout_seconds)) or {"ok": True, "count": 3},
    )

    result = runner.run_continuous_ingestion(
        limit=3,
        poll_interval_seconds=2.0,
        idle_sleep_seconds=5.0,
        timeout_seconds=7.0,
        max_cycles=1,
        now_fn=lambda: next(times),
        sleep_fn=lambda seconds: sleeps.append(seconds),
    )

    assert result["cycles"] == 1
    assert result["published_cycles"] == 1
    assert result["idle_cycles"] == 0
    assert result["last_result"] == {"ok": True, "count": 3}
    assert called == [(3, 7.0)]
    assert sleeps == [2.0]


def test_run_continuous_ingestion_stops_when_requested():
    result = runner.run_continuous_ingestion(
        max_cycles=None,
        stop_requested=lambda: True,
        emit_output=False,
    )
    assert result["ok"] is True
    assert result["stopped"] is True
