from __future__ import annotations

import json
import os
import uuid
from hashlib import sha256
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from bdts.disaster import DisasterRecoveryPublisher, DisasterRecoveryService
from dotenv import load_dotenv

from bdts.capital import CapitalAllocator, CapitalPublisher, default_layer7_config
from bdts.compliance import CompliancePublisher, ComplianceService
from bdts.core import ConfigService
from bdts.execution import ExecutionPublisher, ExecutionService, default_layer12_config
from bdts.kafka import ConfluentKafkaProducer, KafkaTopicMapper
from bdts.lifecycle import LifecyclePublisher, StrategyLifecycleManager
from bdts.oms import OMSPublisher, OrderManagementSystem, default_layer10_config
from bdts.observability import ObservabilityPublisher, ObservabilityService, default_layer17_config
from bdts.performance import PerformancePublisher, PerformanceTrackerService
from bdts.processors import AutoHealingCandleProcessor, Candle, CandleBuilder, Tick, ema, rsi
from bdts.reconciliation import ReconciliationPublisher, ReconciliationService, default_layer11_config
from bdts.risk import RiskEngine, RiskPublisher, default_layer8_config
from bdts.runtime.mode import current_run_mode
from bdts.strategy import StrategyEngine, StrategySignalPublisher
from bdts.support import SupportPublisher, SupportServicesHub
from bdts.validation import SchemaValidationRouter


def _parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, (int, float)):
        numeric = float(value)
        if numeric > 10_000_000_000:
            numeric /= 1000.0
        return datetime.fromtimestamp(numeric, tz=UTC)
    text = str(value).strip()
    if text.isdigit():
        numeric = float(text)
        if numeric > 10_000_000_000:
            numeric /= 1000.0
        return datetime.fromtimestamp(numeric, tz=UTC)
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def normalize_tick_payload(payload: dict[str, Any]) -> dict[str, Any]:
    timestamp = _parse_timestamp(payload.get("timestamp"))
    volume = payload.get("volume", payload.get("last_traded_qty", payload.get("ltq", 0)))
    return {
        "timestamp": int(timestamp.timestamp() * 1000),
        "symbol": str(payload.get("symbol", "")).strip(),
        "index": str(payload.get("index", "NIFTY50")).strip() or "NIFTY50",
        "ltp": float(payload.get("ltp", payload.get("price", 0.0)) or 0.0),
        "volume": float(volume or 0.0),
        "bid": float(payload.get("bid", 0.0) or 0.0),
        "ask": float(payload.get("ask", 0.0) or 0.0),
        "source": str(payload.get("source", "RUNTIME")).strip() or "RUNTIME",
    }


class TickValidationRuntime:
    def __init__(self, producer, topics: KafkaTopicMapper | None = None) -> None:
        self._router = SchemaValidationRouter(producer=producer, topics=topics)

    def handle(self, payload: dict[str, Any], *, now: datetime | None = None) -> bool:
        normalized = normalize_tick_payload(payload)
        event_now = _parse_timestamp(normalized["timestamp"])
        validation_now = now or datetime.now(UTC)
        if current_run_mode() in {"REPLAY", "SIMULATION"}:
            validation_now = event_now + timedelta(seconds=1)
        report = self._router.route(
            payload_type="tick",
            payload=normalized,
            source="runtime_validation_worker",
            now=validation_now,
        )
        return report.passed


class _NoBackfillProvider:
    def fetch_1m(self, symbol: str, index: str, start: datetime, end: datetime) -> list[Candle]:  # noqa: ARG002
        return []


class CandleRuntimeProcessor:
    def __init__(self, flush_after_seconds: float = 1.0) -> None:
        self._flush_after = timedelta(seconds=flush_after_seconds)
        self._healers: dict[str, AutoHealingCandleProcessor] = {}
        self._last_seen: dict[str, datetime] = {}

    def ingest(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        normalized = normalize_tick_payload(payload)
        tick_time = _parse_timestamp(normalized["timestamp"])
        tick = Tick(
            symbol=normalized["symbol"],
            index=normalized["index"],
            price=float(normalized["ltp"]),
            volume=int(normalized["volume"]),
            timestamp=tick_time,
        )
        key = f"{tick.index}:{tick.symbol}"
        healer = self._healers.get(key)
        if healer is None:
            healer = AutoHealingCandleProcessor(builder=CandleBuilder(), backfill_provider=_NoBackfillProvider())
            self._healers[key] = healer
        self._last_seen[key] = tick_time
        return [serialize_candle(candle) for candle in healer.ingest_tick(tick)]

    def flush_idle(self, now: datetime | None = None) -> list[dict[str, Any]]:
        now_ts = now or datetime.now(UTC)
        emitted: list[dict[str, Any]] = []
        for key, last_seen in list(self._last_seen.items()):
            if (now_ts - last_seen) < self._flush_after:
                continue
            healer = self._healers.get(key)
            if healer is None:
                continue
            emitted.extend(serialize_candle(candle) for candle in healer.flush())
            self._last_seen.pop(key, None)
        return emitted

    def flush_all(self) -> list[dict[str, Any]]:
        emitted: list[dict[str, Any]] = []
        for key, healer in list(self._healers.items()):
            emitted.extend(serialize_candle(candle) for candle in healer.flush())
            self._last_seen.pop(key, None)
        return emitted


class StrategyRuntimeAdapter:
    def __init__(self) -> None:
        self._engine = StrategyEngine()
        self._history: dict[str, list[dict[str, Any]]] = {}

    def process_candle(self, candle_payload: dict[str, Any]) -> list[Any]:
        index = str(candle_payload.get("index", "NIFTY50")).strip() or "NIFTY50"
        symbol = str(candle_payload.get("symbol", "")).strip()
        if not symbol:
            return []
        key = f"{index}:{symbol}"
        history = self._history.setdefault(key, [])
        history.append(dict(candle_payload))
        if len(history) > 50:
            del history[: len(history) - 50]

        feature_event = {
            "index": index,
            "stream": "feature",
            "collected_at": _parse_timestamp(candle_payload["timestamp"]).isoformat(),
            "payload": _build_feature_payload(candle_payload, history),
        }
        oi_event = {
            "index": index,
            "stream": "oi_feature",
            "collected_at": feature_event["collected_at"],
            "payload": _build_oi_payload(candle_payload),
        }
        self._engine.process_market_event(feature_event)
        signals = self._engine.process_market_event(oi_event)
        close = float(candle_payload["close"])
        for signal in signals:
            signal.context.setdefault("ltp", close)
            signal.context.setdefault("price", close)
            signal.context.setdefault("close", close)
        return signals


def serialize_candle(candle: Candle) -> dict[str, Any]:
    return {
        "timestamp": int(candle.end.timestamp() * 1000),
        "symbol": candle.symbol,
        "index": candle.index,
        "interval": candle.resolution,
        "open": candle.open,
        "high": candle.high,
        "low": candle.low,
        "close": candle.close,
        "volume": candle.volume,
        "source": candle.source,
        "is_synthetic": candle.source in {"backfill", "synthetic_backfill"},
    }


def _build_feature_payload(candle_payload: dict[str, Any], history: list[dict[str, Any]]) -> dict[str, Any]:
    close = float(candle_payload["close"])
    open_ = float(candle_payload["open"])
    closes = [float(item["close"]) for item in history]
    ema_fast = ema(closes, min(9, len(closes)))
    ema_slow = ema(closes, min(21, len(closes)))
    if len(closes) >= 2:
        period = min(14, max(1, len(closes) - 1))
        rsi_value = rsi(closes, period)
    else:
        rsi_value = 65.0 if close >= open_ else 35.0
    strike = float(candle_payload.get("strike", round(close / 50.0) * 50.0))
    option_type = str(candle_payload.get("option_type", "CE" if close >= open_ else "PE")).upper()
    return {
        "timestamp": _parse_timestamp(candle_payload["timestamp"]).isoformat(),
        "resolution": "1m",
        "symbol": str(candle_payload["symbol"]),
        "strike": strike,
        "option_type": option_type,
        "ltp": close,
        "open": open_,
        "high": float(candle_payload["high"]),
        "low": float(candle_payload["low"]),
        "close": close,
        "volume": int(float(candle_payload.get("volume", 0) or 0)),
        "indicators": {
            "ema_9": round(float(ema_fast), 4),
            "ema_21": round(float(ema_slow), 4),
            "rsi_14": round(float(rsi_value), 4),
        },
    }


def _build_oi_payload(candle_payload: dict[str, Any]) -> dict[str, Any]:
    close = float(candle_payload["close"])
    open_ = float(candle_payload["open"])
    strike = float(candle_payload.get("strike", round(close / 50.0) * 50.0))
    bullish = close >= open_
    return {
        "timestamp": _parse_timestamp(candle_payload["timestamp"]).isoformat(),
        "pcr_oi": 1.15 if bullish else 0.85,
        "max_pain_strike": strike,
        "gamma_wall": strike,
        "signals": ["LONG_BUILDUP", "GAMMA_BREAKOUT"] if bullish else ["SHORT_BUILDUP", "GAMMA_BREAKOUT"],
        "oi_profile": [
            {"strike": strike - 50.0, "ce_oi": 900, "pe_oi": 1100},
            {"strike": strike, "ce_oi": 1500, "pe_oi": 1600},
            {"strike": strike + 50.0, "ce_oi": 1000, "pe_oi": 950},
        ],
    }


def run_validation_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")
    topics = KafkaTopicMapper.from_topics_dict(cfg.get("kafka.topics", {}) or {})
    raw_topics = tuple(dict.fromkeys(("market.nifty50.ticks", topics.raw_topic("quote"))))

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer2-validation",
            "auto.offset.reset": "earliest",
        }
    )
    producer = ConfluentKafkaProducer({"bootstrap.servers": bootstrap_servers})
    runtime = TickValidationRuntime(producer=producer, topics=topics)
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    passed = 0
    rejected = 0
    consumer.subscribe(list(raw_topics))
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            ok = runtime.handle(payload, now=datetime.now(UTC))
            processed += 1
            passed += 1 if ok else 0
            rejected += 0 if ok else 1
            if emit_output:
                print(json.dumps({"ok": True, "worker": "layer2_validation", "processed": processed, "passed": passed, "rejected": rejected}))
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
    return {"ok": True, "processed": processed, "passed": passed, "rejected": rejected}


def run_candle_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    flush_after_seconds: float = 1.0,
    max_messages: int | None = None,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")
    topics = KafkaTopicMapper.from_topics_dict(cfg.get("kafka.topics", {}) or {})

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer4a-candles",
            "auto.offset.reset": "earliest",
        }
    )
    producer = ConfluentKafkaProducer({"bootstrap.servers": bootstrap_servers})
    processor = CandleRuntimeProcessor(flush_after_seconds=flush_after_seconds)
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    candles_published = 0
    consumer.subscribe([topics.validated_ticks])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                for candle_payload in processor.flush_idle(now=datetime.now(UTC)):
                    key = f"{candle_payload['index']}:{candle_payload['symbol']}:{candle_payload['timestamp']}"
                    producer.publish(topics.validated_candles, key=key, value=candle_payload)
                    candles_published += 1
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            for candle_payload in processor.ingest(payload):
                key = f"{candle_payload['index']}:{candle_payload['symbol']}:{candle_payload['timestamp']}"
                producer.publish(topics.validated_candles, key=key, value=candle_payload)
                candles_published += 1
            processed += 1
            if emit_output:
                print(json.dumps({"ok": True, "worker": "layer4a_candles", "processed": processed, "candles_published": candles_published}))
            if max_messages is not None and processed >= max_messages:
                break
        for candle_payload in processor.flush_all():
            key = f"{candle_payload['index']}:{candle_payload['symbol']}:{candle_payload['timestamp']}"
            producer.publish(topics.validated_candles, key=key, value=candle_payload)
            candles_published += 1
    finally:
        consumer.close()
    return {"ok": True, "processed": processed, "candles_published": candles_published}


def run_strategy_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer5-strategy",
            "auto.offset.reset": "earliest",
        }
    )
    producer = ConfluentKafkaProducer({"bootstrap.servers": bootstrap_servers})
    publisher = StrategySignalPublisher(producer)
    adapter = StrategyRuntimeAdapter()
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    signals_published = 0
    consumer.subscribe(["market.validated.candles"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            signals = adapter.process_candle(payload)
            if signals:
                index = str(payload.get("index", "NIFTY50"))
                signals_published += publisher.publish_many(signals, index=index)
            processed += 1
            if emit_output:
                print(json.dumps({"ok": True, "worker": "layer5_strategy", "processed": processed, "signals_published": signals_published}))
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
    return {"ok": True, "processed": processed, "signals_published": signals_published}


def run_lifecycle_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer6-lifecycle",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = LifecyclePublisher(producer)
    manager = StrategyLifecycleManager()
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    validated_published = 0
    decisions_published = 0
    consumer.subscribe(["market.nifty50.signals.raw"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            index = str(payload.get("index", "NIFTY50")).strip() or "NIFTY50"
            event = {
                "index": index,
                "stream": "signal_raw",
                "collected_at": str(payload.get("timestamp", "")),
                "payload": payload,
            }
            decisions = manager.process_event(event)
            if decisions:
                publisher.publish_many(decisions)
                decisions_published += len(decisions)
                validated_published += sum(1 for decision in decisions if decision.decision == "ALLOW")
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer6_lifecycle",
                            "processed": processed,
                            "decisions_published": decisions_published,
                            "validated_published": validated_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
    return {
        "ok": True,
        "processed": processed,
        "decisions_published": decisions_published,
        "validated_published": validated_published,
    }


def run_capital_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer7-capital",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = CapitalPublisher(producer)
    allocator = CapitalAllocator(default_layer7_config())
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    decisions_published = 0
    sized_published = 0
    consumer.subscribe(["market.nifty50.signals.validated"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            index = str(payload.get("index", "NIFTY50")).strip() or "NIFTY50"
            event = {
                "index": index,
                "stream": "signal_validated",
                "collected_at": str(payload.get("timestamp", "")),
                "payload": payload,
            }
            decisions = allocator.process_event(event)
            if decisions:
                decisions_published += publisher.publish_many(decisions)
                sized_published += sum(1 for decision in decisions if decision.decision == "ALLOCATE" and decision.sized_signal)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer7_capital",
                            "processed": processed,
                            "decisions_published": decisions_published,
                            "sized_published": sized_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "decisions_published": decisions_published,
        "sized_published": sized_published,
    }


def run_risk_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer8-risk",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = RiskPublisher(producer)
    engine = RiskEngine(default_layer8_config())
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    decisions_published = 0
    approved_published = 0
    breach_published = 0
    consumer.subscribe(["market.nifty50.signals.sized"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            index = str(payload.get("index", "NIFTY50")).strip() or "NIFTY50"
            event = {
                "index": index,
                "stream": "signal_sized",
                "collected_at": str(payload.get("timestamp", "")),
                "payload": payload,
            }
            decisions = engine.process_event(event)
            if decisions:
                decisions_published += publisher.publish_many(decisions)
                approved_published += sum(1 for decision in decisions if decision.decision == "PASS" and decision.approved_signal)
                breach_published += sum(1 for decision in decisions if decision.decision == "BLOCK" and decision.breach_event)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer8_risk",
                            "processed": processed,
                            "decisions_published": decisions_published,
                            "approved_published": approved_published,
                            "breach_published": breach_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "decisions_published": decisions_published,
        "approved_published": approved_published,
        "breach_published": breach_published,
    }


def run_oms_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer10-oms",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = OMSPublisher(producer)
    oms = OrderManagementSystem(default_layer10_config())
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    order_events_published = 0
    position_events_published = 0
    audit_events_published = 0
    consumer.subscribe(["market.nifty50.signals.risk_validated"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            index = str(payload.get("index", "NIFTY50")).strip() or "NIFTY50"
            event = {
                "index": index,
                "stream": "signal_risk_validated",
                "collected_at": str(payload.get("timestamp", "")),
                "payload": payload,
            }
            result = oms.process_event(event)
            publisher.publish_result(index, result)
            order_events_published += len(result.order_events)
            position_events_published += len(result.position_events)
            audit_events_published += len(result.audit_events)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer10_oms",
                            "processed": processed,
                            "order_events_published": order_events_published,
                            "position_events_published": position_events_published,
                            "audit_events_published": audit_events_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "order_events_published": order_events_published,
        "position_events_published": position_events_published,
        "audit_events_published": audit_events_published,
    }


def run_execution_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer12-execution",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = ExecutionPublisher(producer)
    service = ExecutionService(default_layer12_config())
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    execution_events_published = 0
    audit_events_published = 0
    consumer.subscribe(["market.nifty50.orders.events"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            index = str(payload.get("index", "NIFTY50")).strip() or "NIFTY50"
            result = service.process_event({"stream": "oms_order_event", "payload": payload})
            publisher.publish(index, result)
            execution_events_published += len(result.events)
            audit_events_published += len(result.audits)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer12_execution",
                            "processed": processed,
                            "execution_events_published": execution_events_published,
                            "audit_events_published": audit_events_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "execution_events_published": execution_events_published,
        "audit_events_published": audit_events_published,
    }


def run_reconciliation_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer11-reconciliation",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = ReconciliationPublisher(producer)
    service = ReconciliationService(default_layer11_config())
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    audits_published = 0
    breaches_published = 0
    topic_streams = {
        "market.nifty50.orders.events": "oms_order_event",
        "market.nifty50.positions.events": "oms_position_event",
        "market.nifty50.broker.orders": "broker_order",
        "market.nifty50.broker.executions": "broker_execution",
        "market.nifty50.broker.positions": "broker_position",
    }
    consumer.subscribe(list(topic_streams))
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            stream = topic_streams.get(msg.topic(), "")
            if not stream:
                continue
            index = str(payload.get("index", "NIFTY50")).strip() or "NIFTY50"
            result = service.process_event({"index": index, "stream": stream, "payload": payload})
            publisher.publish(index, result)
            audits_published += len(result.audits)
            breaches_published += len(result.breaches)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer11_reconciliation",
                            "processed": processed,
                            "audits_published": audits_published,
                            "breaches_published": breaches_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "audits_published": audits_published,
        "breaches_published": breaches_published,
    }


def run_support_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer13-support",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = SupportPublisher(producer)
    hub = SupportServicesHub()
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    outputs_published = 0
    idle_tick_sent = False
    topic_mapping = {
        "market.nifty50.risk.breach": "system_event",
        "market.nifty50.reconciliation.breach": "system_event",
        "system.alerts": "system_event",
        "system.config.reload": "config_reload",
    }
    consumer.subscribe(list(topic_mapping))
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                if not idle_tick_sent:
                    result = hub.process_event(
                        {
                            "stream": "scheduler_tick",
                            "payload": {"timestamp": datetime.now(UTC).isoformat()},
                        }
                    )
                    publisher.publish(result)
                    outputs_published += (
                        len(result.notifications)
                        + len(result.scheduler_events)
                        + len(result.config_events)
                        + len(result.audit_logs)
                    )
                    idle_tick_sent = True
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            stream = topic_mapping.get(msg.topic(), "system_event")
            event_payload = payload
            if stream == "system_event":
                severity = str(payload.get("severity", "")).upper()
                if not severity:
                    severity = "CRITICAL"
                message = str(payload.get("message", "")).strip() or str(payload.get("issue_type", "system_event"))
                event_payload = {
                    "severity": severity,
                    "message": message,
                    "timestamp": payload.get("timestamp", datetime.now(UTC).isoformat()),
                }
            elif stream == "config_reload":
                event_payload = {"config": payload.get("config", payload)}
            result = hub.process_event({"stream": stream, "payload": event_payload})
            publisher.publish(result)
            outputs_published += (
                len(result.notifications)
                + len(result.scheduler_events)
                + len(result.config_events)
                + len(result.audit_logs)
            )
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer13_support",
                            "processed": processed,
                            "outputs_published": outputs_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "outputs_published": outputs_published,
    }


def run_observability_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer17-observability",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = ObservabilityPublisher(producer)
    service = ObservabilityService(default_layer17_config())
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    outputs_published = 0
    heartbeat_sent = False
    topic_mapping = {
        "market.nifty50.ticks": "metric",
        "market.validated.ticks": "metric",
        "market.validated.candles": "metric",
        "market.nifty50.signals.raw": "metric",
        "market.nifty50.signals.validated": "metric",
        "market.nifty50.signals.sized": "metric",
        "market.nifty50.signals.risk_validated": "metric",
        "market.nifty50.orders.events": "metric",
        "market.nifty50.execution.events": "metric",
        "market.nifty50.risk.breach": "metric",
        "market.nifty50.reconciliation.breach": "dependency",
    }
    consumer.subscribe(list(topic_mapping))
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                if not heartbeat_sent:
                    now_iso = datetime.now(UTC).isoformat()
                    hb = service.process_event(
                        {
                            "stream": "heartbeat",
                            "payload": {
                                "timestamp": now_iso,
                                "service": "bdts_runtime",
                                "status": "alive",
                            },
                        }
                    )
                    publisher.publish(hb)
                    outputs_published += len(hb.metrics_events) + len(hb.health_events) + len(hb.alert_events)
                    heartbeat_sent = True
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            stream = topic_mapping.get(msg.topic(), "metric")
            now_iso = payload.get("timestamp", datetime.now(UTC).isoformat())
            if stream == "metric":
                event_payload = {
                    "timestamp": now_iso,
                    "layer": _layer_name_from_topic(msg.topic()),
                    "latency_ms": 0.0,
                    "error": msg.topic().endswith(".breach"),
                    "queue_lag": 0.0,
                    "count": 1,
                }
            else:
                event_payload = {
                    "timestamp": now_iso,
                    "dependency": "reconciliation",
                    "status": "DOWN" if payload else "HEALTHY",
                }
            result = service.process_event({"stream": stream, "payload": event_payload})
            publisher.publish(result)
            outputs_published += len(result.metrics_events) + len(result.health_events) + len(result.alert_events)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer17_observability",
                            "processed": processed,
                            "outputs_published": outputs_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "outputs_published": outputs_published,
    }


def run_performance_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer18-performance",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = PerformancePublisher(producer)
    service = PerformanceTrackerService()
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    summaries_published = 0
    alerts_published = 0
    consumer.subscribe(["market.nifty50.execution.events"])
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            state = str(payload.get("state", "")).upper()
            if state not in {"FILLED", "PARTIAL_FILLED"}:
                processed += 1
                if max_messages is not None and processed >= max_messages:
                    break
                continue
            fill_qty = int(payload.get("fill_qty", 0) or 0)
            quantity = max(int(payload.get("quantity", 0) or 0), 1)
            fill_rate = min(1.0, max(0.0, fill_qty / quantity if fill_qty > 0 else 1.0))
            fill_price = float(payload.get("fill_price", payload.get("price", 0.0)) or 0.0)
            order_price = float(payload.get("price", fill_price) or fill_price or 0.0)
            slippage = abs(fill_price - order_price) / order_price if order_price > 0 else 0.0
            result = service.process_event(
                {
                    "stream": "trade_result",
                    "payload": {
                        "timestamp": payload.get("timestamp", datetime.now(UTC).isoformat()),
                        "strategy_name": payload.get("strategy_name", ""),
                        "variant_id": payload.get("variant_id", "v1"),
                        "realized_pnl": 0.0,
                        "slippage": slippage,
                        "fill_rate": fill_rate,
                        "trade_closed": state == "FILLED",
                    },
                }
            )
            summary = result.get("summary")
            alerts = list(result.get("alerts", []) or [])
            if summary:
                publisher.publish_summary(summary)
                summaries_published += 1
            if alerts:
                alerts_published += publisher.publish_alerts(alerts)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer18_performance",
                            "processed": processed,
                            "summaries_published": summaries_published,
                            "alerts_published": alerts_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "summaries_published": summaries_published,
        "alerts_published": alerts_published,
    }


def run_compliance_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer16-compliance",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = CompliancePublisher(producer)
    service = ComplianceService()
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    reports_published = 0
    breaches_published = 0
    exports_published = 0
    topics = [
        "market.nifty50.signals.risk_validated",
        "market.nifty50.execution.events",
        "market.nifty50.reconciliation.breach",
        "market.nifty50.risk.breach",
        "system.audit.logs",
    ]
    consumer.subscribe(topics)
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            source_topic = msg.topic()
            payload = json.loads(msg.value().decode("utf-8"))
            result = service.process_event(source_topic, payload)
            ts = payload.get("timestamp", datetime.now(UTC).isoformat())
            trading_day = _parse_timestamp(ts).date().isoformat()
            report = service.generate_daily_report(trading_day)
            export = service.export_audit(trading_day)
            publisher.publish_daily_report(report)
            reports_published += 1
            breaches = list(result.get("breaches", []) or [])
            if breaches:
                breaches_published += publisher.publish_breaches(breaches)
            exports_published += publisher.publish_audit_export(trading_day, export)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer16_compliance",
                            "processed": processed,
                            "reports_published": reports_published,
                            "breaches_published": breaches_published,
                            "exports_published": exports_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "reports_published": reports_published,
        "breaches_published": breaches_published,
        "exports_published": exports_published,
    }


def run_recovery_worker(
    *,
    stop_requested: Callable[[], bool] | None = None,
    emit_output: bool = False,
    poll_timeout_seconds: float = 0.5,
    max_messages: int | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] = ConfluentKafkaProducer,
) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")
    cfg = ConfigService.load()
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "bdts-layer14-recovery",
            "auto.offset.reset": "earliest",
        }
    )
    producer = producer_factory({"bootstrap.servers": bootstrap_servers})
    publisher = DisasterRecoveryPublisher(producer)
    service = DisasterRecoveryService()
    stop_requested = stop_requested or (lambda: False)
    processed = 0
    outputs_published = 0
    checkpoint_topics = {
        "market.nifty50.orders.events": "oms",
        "market.nifty50.execution.events": "execution",
        "market.nifty50.reconciliation.audit": "reconciliation",
        "system.audit.logs": "support",
    }
    consumer.subscribe([*checkpoint_topics.keys(), "market.nifty50.reconciliation.breach"])
    startup_result = service.process_event(
        {
            "stream": "recovery_startup",
            "payload": {"timestamp": datetime.now(UTC).isoformat()},
        }
    )
    publisher.publish(startup_result)
    outputs_published += len(startup_result.recovery_events) + len(startup_result.audit_events)
    try:
        while not stop_requested():
            msg = consumer.poll(poll_timeout_seconds)
            if msg is None:
                continue
            if msg.error():
                continue
            payload = json.loads(msg.value().decode("utf-8"))
            source_topic = msg.topic()
            timestamp = payload.get("timestamp", datetime.now(UTC).isoformat())
            if source_topic == "market.nifty50.reconciliation.breach":
                severity = str(payload.get("severity", "HIGH")).upper()
                command = "EMERGENCY_STOP" if severity in {"HIGH", "CRITICAL"} else "START_RECOVERY"
                result = service.process_event(
                    {
                        "stream": "recovery_control",
                        "payload": {
                            "command": command,
                            "timestamp": timestamp,
                        },
                    }
                )
            else:
                partition_attr = getattr(msg, "partition", None)
                partition = partition_attr() if callable(partition_attr) else 0
                offset_attr = getattr(msg, "offset", None)
                offset = offset_attr() if callable(offset_attr) else processed
                state_hash = sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:16]
                result = service.process_event(
                    {
                        "stream": "checkpoint_update",
                        "payload": {
                            "service": checkpoint_topics[source_topic],
                            "topic": source_topic,
                            "partition": int(partition or 0),
                            "offset": max(int(offset or 0), 0),
                            "state_hash": state_hash,
                            "timestamp": timestamp,
                        },
                    }
                )
            publisher.publish(result)
            outputs_published += len(result.recovery_events) + len(result.audit_events)
            processed += 1
            if emit_output:
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "worker": "layer14_recovery",
                            "processed": processed,
                            "outputs_published": outputs_published,
                        }
                    )
                )
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        flush = getattr(producer, "flush", None)
        if callable(flush):
            flush()
    return {
        "ok": True,
        "processed": processed,
        "outputs_published": outputs_published,
    }


def _layer_name_from_topic(topic: str) -> str:
    mapping = {
        "market.nifty50.ticks": "layer1",
        "market.validated.ticks": "layer2",
        "market.validated.candles": "layer4",
        "market.nifty50.signals.raw": "layer5",
        "market.nifty50.signals.validated": "layer6",
        "market.nifty50.signals.sized": "layer7",
        "market.nifty50.signals.risk_validated": "layer8",
        "market.nifty50.orders.events": "layer10",
        "market.nifty50.execution.events": "layer12",
        "market.nifty50.risk.breach": "layer8",
    }
    return mapping.get(topic, "runtime")
