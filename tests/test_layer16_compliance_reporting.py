"""
Layer 16 tests — compliance/reporting contract.
"""
from __future__ import annotations

from bdts.compliance import CompliancePublisher, ComplianceService
from bdts.kafka import InMemoryProducer


def _risk_validated_event(correlation_id: str, ts: str) -> dict:
    return {
        "timestamp": ts,
        "event_type": "RISK_VALIDATED",
        "entity_type": "SIGNAL",
        "entity_id": "sig-1",
        "decision": "APPROVED",
        "reason_code": "PASS",
        "correlation_id": correlation_id,
        "strategy_name": "derivatives_aware",
        "variant_id": "v1",
        "realized_pnl": 0.0,
    }


def _execution_event(correlation_id: str, ts: str) -> dict:
    return {
        "timestamp": ts,
        "event_type": "EXECUTION",
        "entity_type": "ORDER",
        "entity_id": "ord-1",
        "decision": "EXECUTED",
        "reason_code": "OK",
        "correlation_id": correlation_id,
        "strategy_name": "derivatives_aware",
        "variant_id": "v1",
        "realized_pnl": 120.0,
        "unrealized_pnl": 30.0,
    }


class TestLayer16ComplianceService:
    def test_daily_report_generation_completeness(self):
        svc = ComplianceService()
        day = "2026-03-29"
        svc.process_event(
            "market.nifty50.signals.risk_validated",
            _risk_validated_event("cid-1", f"{day}T10:00:00+00:00"),
        )
        svc.process_event(
            "market.nifty50.execution.events",
            _execution_event("cid-1", f"{day}T10:01:00+00:00"),
        )
        report = svc.generate_daily_report(day)
        assert report["trading_day"] == day
        assert report["session_window"]["start"] == "09:15"
        assert "totals" in report and "risk_summary" in report and "operations_summary" in report
        assert report["totals"]["trades"] >= 1

    def test_breach_detection_unapproved_and_outside_window(self):
        svc = ComplianceService()
        out = svc.process_event(
            "market.nifty50.execution.events",
            _execution_event("cid-missing", "2026-03-29T03:30:00+00:00"),
        )
        reasons = {b["reason_code"] for b in out["breaches"]}
        assert "OUTSIDE_TRADING_WINDOW" in reasons
        assert "EXECUTION_WITHOUT_RISK_APPROVAL" in reasons

    def test_idempotent_rerun_and_immutable_finalize(self):
        svc = ComplianceService()
        day = "2026-03-29"
        event = _risk_validated_event("cid-1", f"{day}T10:00:00+00:00")
        first = svc.process_event("market.nifty50.signals.risk_validated", event)
        second = svc.process_event("market.nifty50.signals.risk_validated", event)
        assert first["accepted"] is True
        assert second["accepted"] is False

        r1 = svc.finalize_day(day)
        r2 = svc.finalize_day(day)
        assert r1 == r2

    def test_audit_export_schema_completeness(self):
        svc = ComplianceService()
        day = "2026-03-29"
        svc.process_event(
            "market.nifty50.signals.risk_validated",
            _risk_validated_event("cid-1", f"{day}T10:00:00+00:00"),
        )
        recs = svc.export_audit(day)
        assert len(recs) == 1
        required = {
            "timestamp",
            "event_type",
            "entity_type",
            "entity_id",
            "decision",
            "reason_code",
            "correlation_id",
            "source_topic",
            "schema_version",
        }
        assert required.issubset(set(recs[0].keys()))

    def test_deterministic_replay_same_input_same_output(self):
        day = "2026-03-29"
        events = [
            ("market.nifty50.signals.risk_validated", _risk_validated_event("cid-1", f"{day}T10:00:00+00:00")),
            ("market.nifty50.execution.events", _execution_event("cid-1", f"{day}T10:01:00+00:00")),
            (
                "market.nifty50.reconciliation.breach",
                {
                    "timestamp": f"{day}T11:00:00+00:00",
                    "event_type": "RECONCILIATION",
                    "entity_type": "POSITION",
                    "entity_id": "pos-1",
                    "decision": "ESCALATED",
                    "reason_code": "HIGH_UNRESOLVED",
                    "correlation_id": "rec-1",
                },
            ),
        ]
        svc1 = ComplianceService()
        svc2 = ComplianceService()
        for topic, event in events:
            svc1.process_event(topic, event)
            svc2.process_event(topic, event)
        assert svc1.generate_daily_report(day) == svc2.generate_daily_report(day)
        assert svc1.export_audit(day) == svc2.export_audit(day)


class TestLayer16Publisher:
    def test_publisher_topics_contract(self):
        producer = InMemoryProducer()
        publisher = CompliancePublisher(producer)
        report = {
            "trading_day": "2026-03-29",
            "totals": {"trades": 1},
        }
        breaches = [
            {
                "trading_day": "2026-03-29",
                "reason_code": "OUTSIDE_TRADING_WINDOW",
                "correlation_id": "cid-1",
            }
        ]
        audit_records = [{"timestamp": "2026-03-29T10:00:00+00:00"}]

        publisher.publish_daily_report(report)
        publisher.publish_breaches(breaches)
        publisher.publish_audit_export("2026-03-29", audit_records)

        topics = [r.topic for r in producer.records]
        assert "system.compliance.daily_report" in topics
        assert "system.compliance.breach" in topics
        assert "system.compliance.audit_export" in topics
