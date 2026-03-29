#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import os
import random
import sys
import time
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.core import ConfigService
from bdts.kafka import ConfluentKafkaProducer
from bdts.runtime.mode import normalize_run_mode


def _to_epoch_ms(value: Any) -> int:
    if isinstance(value, (int, float)):
        numeric = int(value)
        return numeric if numeric > 10_000_000_000 else numeric * 1000
    text = str(value).strip()
    if not text:
        raise ValueError("timestamp is blank")
    if text.isdigit():
        numeric = int(text)
        return numeric if numeric > 10_000_000_000 else numeric * 1000
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return int(parsed.timestamp() * 1000)


def _to_float(value: Any, default: float = 0.0) -> float:
    if value in (None, ""):
        return default
    return float(value)


def _to_int(value: Any, default: int = 0) -> int:
    if value in (None, ""):
        return default
    return int(float(value))


def default_replay_events() -> list[dict[str, Any]]:
    base = datetime(2026, 3, 27, 9, 15, tzinfo=UTC)
    prices = (22495.0, 22502.5, 22518.0, 22511.5, 22527.0)
    volumes = (1200, 1450, 2100, 1980, 2600)
    events: list[dict[str, Any]] = []
    for idx, (price, volume) in enumerate(zip(prices, volumes, strict=True)):
        ts = int((base + timedelta(seconds=idx)).timestamp() * 1000)
        events.append(
            {
                "timestamp": ts,
                "symbol": "NSE:NIFTY50-INDEX",
                "index": "NIFTY50",
                "ltp": price,
                "volume": volume,
                "bid": round(price - 0.5, 2),
                "ask": round(price + 0.5, 2),
                "source": "REPLAY",
            }
        )
    return events


def load_replay_events(source_path: str | Path | None) -> list[dict[str, Any]]:
    if source_path is None:
        return default_replay_events()
    path = Path(source_path)
    if not path.exists():
        raise FileNotFoundError(f"replay source file not found: {path}")
    if path.suffix.lower() == ".jsonl":
        rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    elif path.suffix.lower() == ".json":
        rows = json.loads(path.read_text())
    elif path.suffix.lower() == ".csv":
        with path.open("r", newline="") as handle:
            rows = list(csv.DictReader(handle))
    else:
        raise ValueError(f"unsupported replay source format: {path.suffix}")
    return [_normalize_event(row, source="REPLAY") for row in rows]


def generate_synthetic_events(
    *,
    seed: int,
    tick_count: int,
    interval_seconds: int,
    symbol: str,
    index: str,
    source: str,
    start_price: float,
    start_volume: int,
) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    start = datetime(2026, 3, 27, 9, 15, tzinfo=UTC)
    price = start_price
    volume = start_volume
    events: list[dict[str, Any]] = []
    for idx in range(tick_count):
        drift = rng.choice((-2.0, -1.0, -0.5, 0.5, 1.0, 2.5))
        spike = 0 if (idx + 1) % 11 else rng.randint(400, 900)
        price = max(1.0, round(price + drift, 2))
        volume += rng.randint(10, 80) + spike
        ts = int((start + timedelta(seconds=idx * interval_seconds)).timestamp() * 1000)
        bid = round(max(0.05, price - 0.4), 2)
        ask = round(price + 0.4, 2)
        events.append(
            {
                "timestamp": ts,
                "symbol": symbol,
                "index": index,
                "ltp": price,
                "volume": volume,
                "bid": bid,
                "ask": ask,
                "source": source,
            }
        )
    return events


def _normalize_event(raw: dict[str, Any], source: str) -> dict[str, Any]:
    price = _to_float(raw.get("ltp", raw.get("price")))
    bid = _to_float(raw.get("bid"), max(price - 0.5, 0.0))
    ask = _to_float(raw.get("ask"), price + 0.5 if price > 0 else 0.0)
    return {
        "timestamp": _to_epoch_ms(raw.get("timestamp")),
        "symbol": str(raw.get("symbol", "NSE:NIFTY50-INDEX")).strip(),
        "index": str(raw.get("index", "NIFTY50")).strip(),
        "ltp": price,
        "volume": _to_int(raw.get("volume"), 0),
        "bid": bid,
        "ask": ask,
        "source": str(raw.get("source", source)).strip() or source,
    }


def _event_delay_seconds(previous: dict[str, Any] | None, current: dict[str, Any], speed_multiplier: float) -> float:
    if previous is None:
        return 0.0
    delta_ms = max(0, int(current["timestamp"]) - int(previous["timestamp"]))
    if speed_multiplier <= 0:
        raise ValueError("speed_multiplier must be > 0")
    return (delta_ms / 1000.0) / speed_multiplier


def publish_tick_stream(
    events: Iterable[dict[str, Any]],
    *,
    bootstrap_servers: str,
    topic: str = "market.nifty50.ticks",
    speed_multiplier: float = 1.0,
    step_mode: bool = False,
    sleep_fn: Callable[[float], None] | None = None,
    step_trigger: Callable[[dict[str, Any]], None] | None = None,
    stop_requested: Callable[[], bool] | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    sleep_fn = sleep_fn or time.sleep
    stop_requested = stop_requested or (lambda: False)
    if step_mode and step_trigger is None:
        raise ValueError("step_mode requires a step_trigger callback")
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    published = 0
    first_timestamp = None
    last_timestamp = None
    previous: dict[str, Any] | None = None
    for raw_event in events:
        if stop_requested():
            break
        event = dict(raw_event)
        if step_mode:
            step_trigger(event)
        else:
            sleep_seconds = _event_delay_seconds(previous, event, speed_multiplier)
            if sleep_seconds > 0:
                sleep_fn(sleep_seconds)
        producer.publish(topic=topic, key=str(event["symbol"]), value=event)
        published += 1
        first_timestamp = first_timestamp or event["timestamp"]
        last_timestamp = event["timestamp"]
        previous = event
    return {
        "ok": True,
        "topic": topic,
        "published": published,
        "first_timestamp": first_timestamp,
        "last_timestamp": last_timestamp,
        "speed_multiplier": speed_multiplier,
        "step_mode": step_mode,
    }


def resolve_replay_events(cfg: ConfigService, run_mode: str) -> list[dict[str, Any]]:
    if run_mode == "SIMULATION":
        synthetic_cfg = cfg.get("runtime.replay.synthetic", {}) or {}
        return generate_synthetic_events(
            seed=int(synthetic_cfg.get("seed", 42)),
            tick_count=int(synthetic_cfg.get("tick_count", 120)),
            interval_seconds=int(synthetic_cfg.get("interval_seconds", 1)),
            symbol=str(synthetic_cfg.get("symbol", "NSE:NIFTY50-INDEX")),
            index=str(synthetic_cfg.get("index", "NIFTY50")),
            source=str(synthetic_cfg.get("source", "SIMULATION")),
            start_price=float(synthetic_cfg.get("start_price", 22500.0)),
            start_volume=int(synthetic_cfg.get("start_volume", 1000)),
        )
    replay_path = cfg.get_str("runtime.replay.source_file", "")
    return load_replay_events(replay_path or None)


def run_replay_ingestion(
    *,
    run_mode: str,
    max_cycles: int | None = None,
    speed_multiplier: float | None = None,
    step_mode: bool | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    step_trigger: Callable[[dict[str, Any]], None] | None = None,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = True,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    normalized_mode = normalize_run_mode(run_mode)
    replay_cfg = cfg.get("runtime.replay", {}) or {}
    resolved_speed = float(speed_multiplier if speed_multiplier is not None else replay_cfg.get("speed_multiplier", 1.0))
    resolved_step = bool(step_mode if step_mode is not None else replay_cfg.get("step_mode", False))

    cycles = 0
    total_published = 0
    last_result: dict[str, Any] | None = None
    while True:
        if stop_requested is not None and stop_requested():
            return {
                "ok": True,
                "run_mode": normalized_mode,
                "stopped": True,
                "cycles": cycles,
                "published": total_published,
                "last_result": last_result,
            }
        events = resolve_replay_events(cfg, normalized_mode)
        last_result = publish_tick_stream(
            events,
            bootstrap_servers=cfg.get_str("kafka.bootstrap_servers", "localhost:9092"),
            speed_multiplier=resolved_speed,
            step_mode=resolved_step,
            sleep_fn=sleep_fn,
            step_trigger=step_trigger,
            stop_requested=stop_requested,
            producer_factory=producer_factory,
        )
        cycles += 1
        total_published += int(last_result["published"])
        if emit_output:
            print(
                json.dumps(
                    {
                        "ok": True,
                        "run_mode": normalized_mode,
                        "cycle": cycles,
                        "published": last_result["published"],
                        "speed_multiplier": resolved_speed,
                        "step_mode": resolved_step,
                    }
                )
            )
        if max_cycles is not None and cycles >= max_cycles:
            break
        if resolved_step:
            break
    return {
        "ok": True,
        "run_mode": normalized_mode,
        "cycles": cycles,
        "published": total_published,
        "last_result": last_result,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Replay or simulate deterministic tick flow into Kafka")
    parser.add_argument("--run-mode", default=os.environ.get("RUN_MODE", "REPLAY"), choices=("LIVE", "REPLAY", "SIMULATION"))
    parser.add_argument("--speed", type=float, default=0.0, help="Replay speed multiplier; 0 uses config")
    parser.add_argument("--step", action="store_true", help="Publish one step at a time (CLI publishes one cycle)")
    parser.add_argument("--cycles", type=int, default=1, help="Replay cycles to run")
    args = parser.parse_args()

    try:
        result = run_replay_ingestion(
            run_mode=args.run_mode,
            max_cycles=args.cycles or None,
            speed_multiplier=args.speed or None,
            step_mode=args.step,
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
