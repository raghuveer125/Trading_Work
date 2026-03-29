"""
Layer 13 tests — support services.
"""
from __future__ import annotations

from datetime import datetime, timezone

from bdts.kafka import InMemoryProducer
from bdts.support import (
    AuditService,
    NotificationService,
    RuntimeConfigController,
    SchedulerService,
    SupportPublisher,
    SupportServicesHub,
)


def _event(stream: str, payload: dict) -> dict:
    return {"stream": stream, "payload": payload}


class TestNotificationService:
    def test_severity_and_dedupe_rules(self):
        svc = NotificationService({"info_enabled": False, "warning_throttle_seconds": 60, "dedupe_ttl_seconds": 60})
        info = svc.build_notification(_event("system_event", {"severity": "INFO", "message": "ok", "timestamp": "2026-03-29T09:00:00+00:00"}))
        assert info is None

        warn1 = svc.build_notification(_event("system_event", {"severity": "WARNING", "message": "latency high", "timestamp": "2026-03-29T09:00:00+00:00"}))
        warn2 = svc.build_notification(_event("system_event", {"severity": "WARNING", "message": "latency high", "timestamp": "2026-03-29T09:00:30+00:00"}))
        assert warn1 is not None
        assert warn2 is None

        crit = svc.build_notification(_event("system_event", {"severity": "CRITICAL", "message": "risk breach", "timestamp": "2026-03-29T09:01:00+00:00"}))
        assert crit is not None
        assert "sms" in crit["channels"]


class TestSchedulerService:
    def test_timezone_and_trading_calendar_awareness(self):
        svc = SchedulerService()
        # Sunday IST: no trading events.
        sunday = datetime.fromisoformat("2026-03-29T03:45:00+00:00")  # 09:15 IST Sunday
        out1 = svc.on_tick(sunday)
        assert out1 == []

        # Monday IST market open event.
        monday_open = datetime.fromisoformat("2026-03-30T03:45:00+00:00")  # 09:15 IST Monday
        out2 = svc.on_tick(monday_open)
        assert any(e["event"] == "MARKET_OPEN_ROUTINE" for e in out2)


class TestRuntimeConfigController:
    def test_safe_reload_with_fallback(self):
        ctl = RuntimeConfigController({"config_version": "support.v1", "notifications": {}})
        ok = ctl.apply({"config_version": "support.v2", "scheduler": {}})
        assert ok.applied is True
        assert ok.config_version == "support.v2"

        bad = ctl.apply({"config_version": "", "scheduler": []})
        assert bad.applied is False
        assert bad.config_version == "support.v2"
        assert "CONFIG_REJECTED" in bad.message


class TestAuditService:
    def test_append_only_immutable_and_idempotent(self):
        audit = AuditService({"schema_version": "audit.v2"})
        ev = _event("risk_breach", {"id": "x", "value": 1})
        rec1 = audit.append(ev)
        rec2 = audit.append(ev)
        assert rec1 is not None
        assert rec2 is None
        assert len(audit.entries) == 1
        assert audit.entries[0]["schema_version"] == "audit.v2"


class TestSupportHubAndPublisher:
    def test_event_bus_hub_outputs_and_topics(self):
        hub = SupportServicesHub()
        producer = InMemoryProducer()
        pub = SupportPublisher(producer)

        # Notification
        r1 = hub.process_event(_event("system_event", {"severity": "CRITICAL", "message": "fatal", "timestamp": "2026-03-30T04:00:00+00:00"}))
        pub.publish(r1)

        # Scheduler tick at Monday market open IST
        r2 = hub.process_event(_event("scheduler_tick", {"timestamp": "2026-03-30T03:45:00+00:00"}))
        pub.publish(r2)

        # Config reload
        r3 = hub.process_event(_event("config_reload", {"config": {"config_version": "support.v3"}}))
        pub.publish(r3)

        topics = [x.topic for x in producer.records]
        assert "system.notifications" in topics
        assert "system.scheduler.events" in topics
        assert "system.config.events" in topics
        assert "system.audit.logs" in topics

