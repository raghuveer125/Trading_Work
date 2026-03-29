"""
Layer 12 tests — execution service adapters/retries/callbacks.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.execution import (
    AdapterResponse,
    ExecutionPublisher,
    ExecutionService,
    NonRetryableExecutionError,
    TemporaryExecutionError,
)
from bdts.kafka import InMemoryProducer


def _iso(minute: int, second: int = 0) -> str:
    return datetime(2026, 3, 29, 12, minute, second, tzinfo=timezone.utc).isoformat()


def _oms_sent(ts: str, order_id: str = "ord_1", state: str = "SENT", note: str | None = None) -> dict:
    payload = {
        "order_id": order_id,
        "idempotency_key": f"idem-{order_id}",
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
        "state": state,
        "timestamp": ts,
    }
    if note:
        payload["note"] = note
    return {"stream": "oms_order_event", "payload": payload}


class _LiveClientOK:
    def place_order(self, order_event):
        return {"broker_order_id": f"live-{order_event['order_id']}", "state": "ACKNOWLEDGED"}


class _AdapterTransientThenOK:
    def __init__(self, fail_n: int):
        self._remaining = fail_n

    def place_order(self, order_event):
        if self._remaining > 0:
            self._remaining -= 1
            raise TemporaryExecutionError("temporary")
        return AdapterResponse(
            broker_order_id=f"live-{order_event['order_id']}",
            state="FILLED",
            filled_qty=int(order_event["quantity"]),
            fill_price=float(order_event["price"]),
        )


class _AdapterAlwaysFail:
    def place_order(self, order_event):
        raise TemporaryExecutionError("timeout")


class _AdapterPermanentFail:
    def place_order(self, order_event):
        raise NonRetryableExecutionError("bad request")


class TestLayer12ExecutionService:
    def test_paper_mode_instant_fill(self):
        svc = ExecutionService({"mode": "paper"})
        res = svc.process_event(_oms_sent(_iso(0), "ord_p1"))
        streams = [e["stream"] for e in res.events]
        assert "execution_update" in streams
        assert "broker_order" in streams
        assert "broker_execution" in streams
        state = [e for e in res.events if e["stream"] == "execution_update"][0]["payload"]["state"]
        assert state == "FILLED"

    def test_live_mode_acknowledged(self):
        svc = ExecutionService({"mode": "live"}, live_adapter=_LiveClientOK())
        res = svc.process_event(_oms_sent(_iso(1), "ord_l1"))
        update = [e for e in res.events if e["stream"] == "execution_update"][0]["payload"]
        assert update["state"] == "ACKNOWLEDGED"
        assert update["broker_order_id"] == "live-ord_l1"

    def test_retry_then_success(self):
        svc = ExecutionService({"mode": "live", "retry": {"max_retries": 2}}, live_adapter=_AdapterTransientThenOK(1))
        res = svc.process_event(_oms_sent(_iso(2), "ord_r1"))
        update = [e for e in res.events if e["stream"] == "execution_update"][0]["payload"]
        assert update["state"] == "FILLED"
        assert update["retry_count"] == 1

    def test_retry_exhausted_rejected(self):
        svc = ExecutionService({"mode": "live", "retry": {"max_retries": 1}}, live_adapter=_AdapterAlwaysFail())
        res = svc.process_event(_oms_sent(_iso(3), "ord_r2"))
        update = [e for e in res.events if e["stream"] == "execution_update"][0]["payload"]
        assert update["state"] == "REJECTED"
        assert any(a["decision"] == "EXECUTION_FAILED" for a in res.audits)

    def test_replay_safety_duplicate_sent_ignored(self):
        svc = ExecutionService({"mode": "paper"})
        first = svc.process_event(_oms_sent(_iso(4), "ord_d1"))
        second = svc.process_event(_oms_sent(_iso(4), "ord_d1"))
        assert len(first.events) > 0
        assert len(second.events) == 0
        assert any(a["reason"] == "REPLAY_DUPLICATE_SEND" for a in second.audits)

    def test_broker_callback_to_events(self):
        svc = ExecutionService({"mode": "paper"})
        cb = {
            "stream": "broker_callback",
            "payload": {
                "order_id": "ord_cb1",
                "idempotency_key": "idem-cb1",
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
                "state": "PARTIAL_FILLED",
                "broker_order_id": "live-1",
                "fill_qty": 40,
                "fill_price": 101.0,
                "timestamp": _iso(5),
            },
        }
        res = svc.process_event(cb)
        streams = [e["stream"] for e in res.events]
        assert "execution_update" in streams
        assert "broker_order" in streams
        assert "broker_execution" in streams


class TestLayer12ExecutionPublisher:
    def test_publisher_topics(self):
        svc = ExecutionService({"mode": "paper"})
        res = svc.process_event(_oms_sent(_iso(6), "ord_pub1"))
        producer = InMemoryProducer()
        pub = ExecutionPublisher(producer)
        pub.publish("NIFTY50", res)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.execution.events" in topics
        assert "market.nifty50.broker.orders" in topics
        assert "market.nifty50.broker.executions" in topics
        assert "market.nifty50.execution.audit" in topics

