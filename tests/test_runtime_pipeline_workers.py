from __future__ import annotations

from datetime import UTC, datetime, timedelta

from bdts.kafka import InMemoryProducer
from bdts.runtime.pipeline_workers import (
    CandleRuntimeProcessor,
    StrategyRuntimeAdapter,
    TickValidationRuntime,
    normalize_tick_payload,
    run_capital_worker,
    run_compliance_worker,
    run_execution_worker,
    run_lifecycle_worker,
    run_observability_worker,
    run_oms_worker,
    run_performance_worker,
    run_recovery_worker,
    run_reconciliation_worker,
    run_risk_worker,
    run_support_worker,
)


def test_normalize_tick_payload_accepts_iso_timestamp():
    payload = normalize_tick_payload(
        {
            "timestamp": "2026-03-29T09:15:00+00:00",
            "symbol": "NSE:NIFTY50-INDEX",
            "ltp": 22500.0,
            "last_traded_qty": 12,
            "bid": 22499.8,
            "ask": 22500.2,
        }
    )
    assert payload["symbol"] == "NSE:NIFTY50-INDEX"
    assert payload["volume"] == 12.0
    assert isinstance(payload["timestamp"], int)


def test_tick_validation_runtime_routes_valid_tick_to_validated_topic():
    producer = InMemoryProducer()
    runtime = TickValidationRuntime(producer)
    ok = runtime.handle(
        {
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "symbol": "NSE:NIFTY50-INDEX",
            "index": "NIFTY50",
            "ltp": 22500.0,
            "volume": 10,
            "bid": 22499.9,
            "ask": 22500.1,
            "source": "REPLAY",
        },
        now=datetime.now(UTC),
    )
    assert ok is True
    assert producer.records[0].topic == "market.validated.ticks"


def test_tick_validation_runtime_accepts_historical_tick_in_replay(monkeypatch):
    monkeypatch.setenv("RUN_MODE", "REPLAY")
    producer = InMemoryProducer()
    runtime = TickValidationRuntime(producer)
    ok = runtime.handle(
        {
            "timestamp": int(datetime(2026, 3, 27, 9, 15, tzinfo=UTC).timestamp() * 1000),
            "symbol": "NSE:NIFTY50-INDEX",
            "index": "NIFTY50",
            "ltp": 22500.0,
            "volume": 10,
            "bid": 22499.9,
            "ask": 22500.1,
            "source": "REPLAY",
        }
    )
    assert ok is True
    assert producer.records[0].topic == "market.validated.ticks"


def test_candle_runtime_processor_flushes_idle_bucket():
    processor = CandleRuntimeProcessor(flush_after_seconds=1.0)
    first = {
        "timestamp": int(datetime(2026, 3, 29, 9, 15, 0, tzinfo=UTC).timestamp() * 1000),
        "symbol": "NSE:NIFTY50-INDEX",
        "index": "NIFTY50",
        "ltp": 22500.0,
        "volume": 10,
        "bid": 22499.8,
        "ask": 22500.2,
        "source": "REPLAY",
    }
    second = dict(first)
    second["timestamp"] = int(datetime(2026, 3, 29, 9, 15, 20, tzinfo=UTC).timestamp() * 1000)
    second["ltp"] = 22502.0
    assert processor.ingest(first) == []
    assert processor.ingest(second) == []
    candles = processor.flush_idle(now=datetime(2026, 3, 29, 9, 15, 22, tzinfo=UTC) + timedelta(seconds=1))
    assert len(candles) == 1
    assert candles[0]["interval"] == "1m"
    assert candles[0]["close"] == 22502.0


def test_strategy_runtime_adapter_emits_signal_from_candle():
    adapter = StrategyRuntimeAdapter()
    signals = adapter.process_candle(
        {
            "timestamp": int(datetime(2026, 3, 29, 9, 16, 0, tzinfo=UTC).timestamp() * 1000),
            "symbol": "NSE:NIFTY50-INDEX",
            "index": "NIFTY50",
            "interval": "1m",
            "open": 22500.0,
            "high": 22510.0,
            "low": 22495.0,
            "close": 22508.0,
            "volume": 100,
            "source": "REPLAY",
        }
    )
    assert len(signals) >= 1
    assert signals[0].signal_type in {"BUY", "SELL"}


def test_run_lifecycle_worker_publishes_validated_signal(monkeypatch):
    messages = [
        {
            "timestamp": datetime(2026, 3, 29, 9, 16, tzinfo=UTC).isoformat(),
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "config_version": "layer5.v2",
            "symbol": "NIFTY28MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": "BUY",
            "confidence_score": 0.8,
            "trace": {"inputs": {}, "rules_triggered": [], "scores": {}, "final_confidence": 0.8},
            "tags": ["GAMMA_BREAKOUT"],
        }
    ]

    class _FakeMsg:
        def __init__(self, payload):
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(payload) for payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_lifecycle_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["validated_published"] == 1
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.signals.validated" in topics


def test_run_capital_worker_publishes_sized_signal(monkeypatch):
    messages = [
        {
            "timestamp": datetime(2026, 3, 29, 9, 16, tzinfo=UTC).isoformat(),
            "index": "NIFTY50",
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "config_version": "layer5.v2",
            "symbol": "NIFTY28MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": "BUY",
            "confidence_score": 0.8,
            "trace": {"inputs": {}, "rules_triggered": [], "scores": {}, "final_confidence": 0.8},
            "tags": ["GAMMA_BREAKOUT"],
        }
    ]

    class _FakeMsg:
        def __init__(self, payload):
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(payload) for payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_capital_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["sized_published"] == 1
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.signals.sized" in topics


def test_run_risk_worker_publishes_approved_signal(monkeypatch):
    messages = [
        {
            "timestamp": datetime.now(UTC).isoformat(),
            "index": "NIFTY50",
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "config_version": "layer7.v1",
            "symbol": "NIFTY28MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": "BUY",
            "confidence_score": 0.8,
            "capital": {"allocated_inr": 50000.0},
            "trace": {"inputs": {}, "rules_triggered": [], "scores": {}, "final_confidence": 0.8},
            "tags": ["GAMMA_BREAKOUT"],
        }
    ]

    class _FakeMsg:
        def __init__(self, payload):
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(payload) for payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_risk_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["approved_published"] == 1
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.signals.risk_validated" in topics


def test_run_oms_worker_publishes_order_events(monkeypatch):
    messages = [
        {
            "timestamp": datetime.now(UTC).isoformat(),
            "index": "NIFTY50",
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "symbol": "NIFTY29MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": "BUY",
            "capital": {"allocated_inr": 50000.0},
            "ltp": 100.0,
        }
    ]

    class _FakeMsg:
        def __init__(self, payload):
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(payload) for payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_oms_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["order_events_published"] == 2
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.orders.events" in topics


def test_run_execution_worker_publishes_execution_events(monkeypatch):
    messages = [
        {
            "order_id": "ord_1",
            "idempotency_key": "idem-ord_1",
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "index": "NIFTY50",
            "symbol": "NIFTY29MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": "BUY",
            "quantity": 100,
            "price": 100.0,
            "order_type": "MARKET",
            "state": "SENT",
            "timestamp": datetime.now(UTC).isoformat(),
        }
    ]

    class _FakeMsg:
        def __init__(self, payload):
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(payload) for payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_execution_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["execution_events_published"] >= 1
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.execution.events" in topics


def test_run_reconciliation_worker_publishes_audit(monkeypatch):
    messages = [
        (
            "market.nifty50.orders.events",
            {
                "index": "NIFTY50",
                "order_id": "ord_1",
                "state": "SENT",
                "quantity": 100,
                "filled_qty": 0,
                "avg_fill_price": 100.0,
                "timestamp": datetime.now(UTC).isoformat(),
            },
        ),
        (
            "market.nifty50.broker.orders",
            {
                "index": "NIFTY50",
                "order_id": "ord_1",
                "state": "FILLED",
                "quantity": 100,
                "filled_qty": 100,
                "avg_fill_price": 100.0,
                "timestamp": datetime.now(UTC).isoformat(),
            },
        ),
    ]

    class _FakeMsg:
        def __init__(self, topic, payload):
            self._topic = topic
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

        def topic(self):
            return self._topic

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(topic, payload) for topic, payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_reconciliation_worker(
        stop_requested=lambda: False,
        max_messages=2,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["audits_published"] >= 1
    topics = [record.topic for record in producer.records]
    assert "market.nifty50.reconciliation.audit" in topics


def test_run_support_worker_publishes_support_outputs(monkeypatch):
    messages = [
        (
            "market.nifty50.risk.breach",
            {
                "timestamp": datetime.now(UTC).isoformat(),
                "issue_type": "RISK_LIMIT",
            },
        ),
    ]

    class _FakeMsg:
        def __init__(self, topic, payload):
            self._topic = topic
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

        def topic(self):
            return self._topic

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(topic, payload) for topic, payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_support_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["outputs_published"] >= 2
    topics = [record.topic for record in producer.records]
    assert "system.notifications" in topics
    assert "system.audit.logs" in topics


def test_run_observability_worker_publishes_metrics_and_health(monkeypatch):
    messages = [
        (
            "market.nifty50.signals.raw",
            {
                "timestamp": datetime.now(UTC).isoformat(),
            },
        ),
    ]

    class _FakeMsg:
        def __init__(self, topic, payload):
            self._topic = topic
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

        def topic(self):
            return self._topic

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(topic, payload) for topic, payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_observability_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["outputs_published"] >= 2
    topics = [record.topic for record in producer.records]
    assert "system.observability.metrics" in topics
    assert "system.observability.health" in topics


def test_run_performance_worker_publishes_summary(monkeypatch):
    messages = [
        {
            "timestamp": datetime.now(UTC).isoformat(),
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "state": "FILLED",
            "quantity": 100,
            "fill_qty": 100,
            "price": 100.0,
            "fill_price": 100.0,
        }
    ]

    class _FakeMsg:
        def __init__(self, payload):
            self._payload = payload

        def error(self):
            return None

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(payload) for payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_performance_worker(
        stop_requested=lambda: False,
        max_messages=1,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["summaries_published"] == 1
    topics = [record.topic for record in producer.records]
    assert "system.performance.summary" in topics


def test_run_compliance_worker_publishes_report_and_export(monkeypatch):
    now = datetime.now(UTC).isoformat()
    messages = [
        (
            "market.nifty50.signals.risk_validated",
            {
                "timestamp": now,
                "strategy_name": "derivatives_aware",
                "variant_id": "v1",
                "symbol": "NSE:NIFTY50-INDEX",
                "strike": 22500,
                "option_type": "CE",
                "allocated_capital": 10000,
                "confidence_score": 0.8,
                "risk_status": "APPROVED",
                "correlation_id": "cid-1",
            },
        ),
        (
            "market.nifty50.execution.events",
            {
                "timestamp": now,
                "event_type": "EXECUTION",
                "entity_type": "ORDER",
                "entity_id": "ord-1",
                "decision": "EXECUTED",
                "reason_code": "OK",
                "correlation_id": "cid-1",
                "strategy_name": "derivatives_aware",
                "variant_id": "v1",
                "realized_pnl": 125.0,
                "unrealized_pnl": 0.0,
            },
        ),
    ]

    class _FakeMsg:
        def __init__(self, topic, payload):
            self._topic = topic
            self._payload = payload

        def error(self):
            return None

        def topic(self):
            return self._topic

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(topic, payload) for topic, payload in messages]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_compliance_worker(
        stop_requested=lambda: False,
        max_messages=2,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["reports_published"] == 2
    assert result["exports_published"] >= 2
    topics = [record.topic for record in producer.records]
    assert "system.compliance.daily_report" in topics
    assert "system.compliance.audit_export" in topics


def test_run_recovery_worker_publishes_startup_and_checkpoint_events(monkeypatch):
    now = datetime.now(UTC).isoformat()
    messages = [
        (
            "market.nifty50.orders.events",
            {
                "timestamp": now,
                "order_id": "ord-1",
                "state": "FILLED",
                "strategy_name": "derivatives_aware",
            },
        ),
        (
            "market.nifty50.execution.events",
            {
                "timestamp": now,
                "entity_id": "ord-1",
                "event_type": "EXECUTION",
                "decision": "EXECUTED",
            },
        ),
    ]

    class _FakeMsg:
        def __init__(self, topic, payload, partition=0, offset=0):
            self._topic = topic
            self._payload = payload
            self._partition = partition
            self._offset = offset

        def error(self):
            return None

        def topic(self):
            return self._topic

        def value(self):
            import json
            return json.dumps(self._payload).encode("utf-8")

        def partition(self):
            return self._partition

        def offset(self):
            return self._offset

    class _FakeConsumer:
        def __init__(self, conf):  # noqa: ARG002
            self._items = [_FakeMsg(topic, payload, offset=index) for index, (topic, payload) in enumerate(messages)]

        def subscribe(self, topics):  # noqa: ARG002
            return None

        def poll(self, timeout):  # noqa: ARG002
            return self._items.pop(0) if self._items else None

        def close(self):
            return None

    class _Cfg:
        def get_str(self, key, default=""):
            if key == "kafka.bootstrap_servers":
                return "localhost:9092"
            return default

    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setattr("bdts.runtime.pipeline_workers.ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _Cfg())}))
    monkeypatch.setitem(__import__("sys").modules, "confluent_kafka", type("M", (), {"Consumer": _FakeConsumer}))
    result = run_recovery_worker(
        stop_requested=lambda: False,
        max_messages=2,
        emit_output=False,
        producer_factory=lambda conf: producer,  # type: ignore[arg-type]
    )
    assert result["processed"] == 2
    assert result["outputs_published"] >= 4
    topics = [record.topic for record in producer.records]
    assert "system.recovery.events" in topics
    assert "system.recovery.audit" in topics
