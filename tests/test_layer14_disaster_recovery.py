"""
Layer 14 tests — disaster recovery service.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.disaster import DisasterRecoveryPublisher, DisasterRecoveryService
from bdts.kafka import InMemoryProducer


def _iso(minute: int, second: int = 0) -> str:
    return datetime(2026, 3, 29, 13, minute, second, tzinfo=timezone.utc).isoformat()


def _checkpoint(offset: int, ts: str) -> dict:
    return {
        "stream": "checkpoint_update",
        "payload": {
            "service": "oms",
            "topic": "market.nifty50.orders.events",
            "partition": 0,
            "offset": offset,
            "state_hash": f"h{offset}",
            "timestamp": ts,
        },
    }


def _replay(event_id: str, offset: int, ts: str) -> dict:
    return {
        "stream": "recovery_replay",
        "payload": {
            "event_id": event_id,
            "stream": "oms_order_event",
            "topic": "market.nifty50.orders.events",
            "partition": 0,
            "offset": offset,
            "timestamp": ts,
        },
    }


class TestLayer14Recovery:
    def test_checkpoint_monotonicity(self):
        svc = DisasterRecoveryService()
        ok = svc.process_event(_checkpoint(10, _iso(0)))
        bad = svc.process_event(_checkpoint(9, _iso(1)))
        assert any(x["event"] == "CHECKPOINT_SAVED" for x in ok.recovery_events)
        assert any(x["event"] == "CHECKPOINT_REJECTED" for x in bad.audit_events)

    def test_replay_idempotency(self):
        svc = DisasterRecoveryService()
        first = svc.process_event(_replay("e1", 11, _iso(2)))
        dup = svc.process_event(_replay("e1", 11, _iso(3)))
        assert any(x["event"] == "REPLAY_APPLIED" for x in first.recovery_events)
        assert any(x["event"] == "REPLAY_SKIPPED" for x in dup.audit_events)

    def test_emergency_stop_blocks_replay_until_resume(self):
        svc = DisasterRecoveryService()
        svc.process_event({"stream": "recovery_control", "payload": {"command": "EMERGENCY_STOP", "timestamp": _iso(4)}})
        blocked = svc.process_event(_replay("e2", 12, _iso(5)))
        assert any(x["event"] == "REPLAY_BLOCKED" for x in blocked.audit_events)

        svc.process_event({"stream": "recovery_control", "payload": {"command": "RESUME", "timestamp": _iso(6)}})
        ok = svc.process_event(_replay("e2", 12, _iso(7)))
        assert any(x["event"] == "REPLAY_APPLIED" for x in ok.recovery_events)

    def test_startup_summary_is_deterministic(self):
        svc = DisasterRecoveryService()
        svc.process_event(_checkpoint(20, _iso(8)))
        first = svc.process_event({"stream": "recovery_startup", "payload": {"timestamp": _iso(9)}})
        second = svc.process_event({"stream": "recovery_startup", "payload": {"timestamp": _iso(9)}})
        assert first.recovery_events[0]["checkpoints"] == second.recovery_events[0]["checkpoints"]


class TestLayer14Publisher:
    def test_publisher_topics(self):
        svc = DisasterRecoveryService()
        result = svc.process_event(_checkpoint(30, _iso(10)))
        producer = InMemoryProducer()
        pub = DisasterRecoveryPublisher(producer)
        pub.publish(result)
        topics = [x.topic for x in producer.records]
        assert "system.recovery.events" in topics
        assert "system.recovery.audit" in topics

