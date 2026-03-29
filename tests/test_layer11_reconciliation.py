"""
Layer 11 tests — reconciliation service.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bdts.kafka import InMemoryProducer
from bdts.reconciliation import ReconciliationPublisher, ReconciliationService


def _iso(minute: int, second: int = 0) -> str:
    return datetime(2026, 3, 29, 11, minute, second, tzinfo=timezone.utc).isoformat()


def _oms_order(order_id: str, state: str, minute: int, qty: int = 100, filled_qty: int = 0, avg: float = 100.0) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "oms_order_event",
        "payload": {
            "order_id": order_id,
            "state": state,
            "quantity": qty,
            "filled_qty": filled_qty,
            "avg_fill_price": avg,
            "timestamp": _iso(minute),
        },
    }


def _broker_order(order_id: str, state: str, minute: int, qty: int = 100, filled_qty: int = 0, avg: float = 100.0) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "broker_order",
        "payload": {
            "order_id": order_id,
            "state": state,
            "quantity": qty,
            "filled_qty": filled_qty,
            "avg_fill_price": avg,
            "timestamp": _iso(minute),
        },
    }


def _oms_pos(minute: int, qty: int, avg: float = 100.0, rpnl: float = 0.0) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "oms_position_event",
        "payload": {
            "symbol": "NIFTY29MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "net_quantity": qty,
            "avg_price": avg,
            "realized_pnl": rpnl,
            "timestamp": _iso(minute),
        },
    }


def _broker_pos(minute: int, qty: int, avg: float = 100.0, rpnl: float = 0.0) -> dict:
    return {
        "index": "NIFTY50",
        "stream": "broker_position",
        "payload": {
            "symbol": "NIFTY29MAR2622600CE",
            "strike": 22600.0,
            "option_type": "CE",
            "net_quantity": qty,
            "avg_price": avg,
            "realized_pnl": rpnl,
            "timestamp": _iso(minute),
        },
    }


class TestReconciliationService:
    def test_grace_window_prevents_false_ghost_order(self):
        svc = ReconciliationService({"window": {"grace_seconds": 60}})
        out = svc.process_event(_oms_order("o1", "SENT", 0))
        assert len(out.breaches) == 0

    def test_ghost_and_unknown_broker_orders_escalate(self):
        svc = ReconciliationService({"window": {"grace_seconds": 0}})
        out1 = svc.process_event(_oms_order("o2", "SENT", 0))
        assert any(a["issue_type"] == "GHOST_ORDER" for a in out1.audits)
        assert any(b["issue_type"] == "GHOST_ORDER" for b in out1.breaches)

        out2 = svc.process_event(_broker_order("x1", "FILLED", 1))
        assert any(a["issue_type"] == "UNKNOWN_BROKER_ORDER" for a in out2.audits)
        assert any(b["issue_type"] == "UNKNOWN_BROKER_ORDER" for b in out2.breaches)

    def test_status_mismatch_and_missing_fill_auto_corrected_idempotently(self):
        svc = ReconciliationService({"window": {"grace_seconds": 0}})
        svc.process_event(_oms_order("o3", "SENT", 0, filled_qty=0, avg=100.0))
        out = svc.process_event(_broker_order("o3", "FILLED", 1, filled_qty=50, avg=102.0))
        assert any(a["issue_type"] == "STATUS_MISMATCH" and a["action"] == "AUTO_CORRECTED" for a in out.audits)
        assert any(a["issue_type"] == "MISSING_FILL" and a["action"] == "AUTO_CORRECTED" for a in out.audits)

        # Replay same broker order should not escalate.
        out2 = svc.process_event(_broker_order("o3", "FILLED", 1, filled_qty=50, avg=102.0))
        assert not any(b["issue_type"] in {"STATUS_MISMATCH", "MISSING_FILL"} for b in out2.breaches)

    def test_position_drift_warn_vs_breach(self):
        svc = ReconciliationService(
            {
                "drift": {
                    "qty_warn_threshold": 1,
                    "qty_breach_threshold": 3,
                    "avg_price_drift_warn_pct": 0.001,
                    "avg_price_drift_breach_pct": 0.01,
                    "pnl_drift_warn_inr": 50.0,
                    "pnl_drift_breach_inr": 500.0,
                }
            }
        )
        svc.process_event(_oms_pos(0, qty=10, avg=100.0, rpnl=0.0))
        out = svc.process_event(_broker_pos(1, qty=11, avg=100.2, rpnl=60.0))
        assert any(a["entity_type"] == "POSITION" for a in out.audits)
        assert not any(b["entity_type"] == "POSITION" for b in out.breaches)

        out2 = svc.process_event(_broker_pos(2, qty=20, avg=105.0, rpnl=2000.0))
        assert any(b["issue_type"] in {"QTY_DRIFT", "AVG_PRICE_DRIFT", "PNL_DRIFT"} for b in out2.breaches)


class TestReconciliationPublisher:
    def test_publishes_audit_and_breach_topics(self):
        svc = ReconciliationService({"window": {"grace_seconds": 0}})
        result = svc.process_event(_oms_order("o4", "SENT", 0))
        producer = InMemoryProducer()
        pub = ReconciliationPublisher(producer)
        pub.publish("NIFTY50", result)
        topics = [r.topic for r in producer.records]
        assert "market.nifty50.reconciliation.audit" in topics
        assert "market.nifty50.reconciliation.breach" in topics

