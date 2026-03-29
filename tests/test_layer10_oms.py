"""
Layer 10 tests — OMS idempotency, state machine, and position management.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.oms import OMSPublisher, OrderManagementSystem


def _iso(minute: int, second: int = 0) -> str:
    return datetime(2026, 3, 29, 10, minute, second, tzinfo=timezone.utc).isoformat()


def _risk_validated_signal(ts: str, signal_type: str = "BUY", price: float = 100.0, capital: float = 50000.0) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "signal_risk_validated",
        "payload": {
            "timestamp": ts,
            "strategy_name": "derivatives_aware",
            "variant_id": "v1",
            "symbol": "NIFTY29MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "signal_type": signal_type,
            "capital": {"allocated_inr": capital},
            "ltp": price,
        },
    }


def _exec_update(order_id: str, state: str, ts: str, fill_qty: int = 0, fill_price: float = 100.0) -> dict:
    return {
        "stream": "execution_update",
        "payload": {
            "order_id": order_id,
            "state": state,
            "timestamp": ts,
            "fill_qty": fill_qty,
            "fill_price": fill_price,
        },
    }


class TestLayer10OMS:
    def test_signal_to_order_intent_and_state_flow(self):
        oms = OrderManagementSystem()
        result = oms.process_event(_risk_validated_signal(_iso(0)))
        assert len(result.order_events) == 2
        assert result.order_events[0]["from_state"] == "NEW"
        assert result.order_events[0]["state"] == "VALIDATED"
        assert result.order_events[1]["from_state"] == "VALIDATED"
        assert result.order_events[1]["state"] == "SENT"

    def test_idempotency_prevents_duplicate_order_creation(self):
        oms = OrderManagementSystem()
        first = oms.process_event(_risk_validated_signal(_iso(1)))
        second = oms.process_event(_risk_validated_signal(_iso(1)))
        assert len(first.order_events) == 2
        assert len(second.order_events) == 0
        assert any(a["reason"] == "DUPLICATE_IDEMPOTENCY_KEY" for a in second.audit_events)

    def test_transition_validation_blocks_invalid_path(self):
        oms = OrderManagementSystem()
        create = oms.process_event(_risk_validated_signal(_iso(2)))
        order_id = create.order_events[-1]["order_id"]
        invalid = oms.process_event(_exec_update(order_id, "CLOSED", _iso(2, 5)))
        assert len(invalid.order_events) == 0
        assert any(a["decision"] == "REJECT_TRANSITION" for a in invalid.audit_events)

    def test_retry_is_idempotent_and_bounded(self):
        oms = OrderManagementSystem({"retry": {"max_retries": 1}})
        create = oms.process_event(_risk_validated_signal(_iso(3)))
        order_id = create.order_events[-1]["order_id"]
        first_retry = oms.process_event({"stream": "retry_order", "payload": {"order_id": order_id, "timestamp": _iso(3, 10)}})
        second_retry = oms.process_event({"stream": "retry_order", "payload": {"order_id": order_id, "timestamp": _iso(3, 20)}})
        assert len(first_retry.order_events) == 1
        assert first_retry.order_events[0]["note"] == "RETRY"
        assert any(a["decision"] == "RETRY_SKIPPED" and a["reason"] == "MAX_RETRIES_REACHED" for a in second_retry.audit_events)

    def test_position_netting_merges_multiple_orders(self):
        oms = OrderManagementSystem()
        a = oms.process_event(_risk_validated_signal(_iso(4), signal_type="BUY", price=100.0, capital=50000.0))
        order_a = a.order_events[-1]["order_id"]
        oms.process_event(_exec_update(order_a, "FILLED", _iso(4, 10), fill_qty=500, fill_price=100.0))

        b = oms.process_event(_risk_validated_signal(_iso(5), signal_type="BUY", price=110.0, capital=22000.0))
        order_b = b.order_events[-1]["order_id"]
        filled_b = oms.process_event(_exec_update(order_b, "FILLED", _iso(5, 10), fill_qty=200, fill_price=110.0))

        assert len(filled_b.position_events) == 1
        pos = filled_b.position_events[0]
        assert pos["net_quantity"] == 700
        assert round(pos["avg_price"], 2) == round(((500 * 100.0) + (200 * 110.0)) / 700, 2)


class TestLayer10Publisher:
    def test_publisher_topics(self):
        oms = OrderManagementSystem()
        result = oms.process_event(_risk_validated_signal(_iso(6)))
        producer = InMemoryProducer()
        pub = OMSPublisher(producer)
        pub.publish_result("NIFTY50", result)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.orders.events" in topics
        assert "market.nifty50.orders.audit" in topics

