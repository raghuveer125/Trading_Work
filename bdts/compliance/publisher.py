"""
Layer 16 compliance publisher contracts.
"""
from __future__ import annotations

from typing import Any

from bdts.kafka.producer import MessageProducer


class CompliancePublisher:
    def __init__(self, producer: MessageProducer) -> None:
        self._producer = producer

    def publish_daily_report(self, report: dict[str, Any]) -> None:
        trading_day = str(report.get("trading_day", ""))
        self._producer.publish(
            topic="system.compliance.daily_report",
            key=trading_day or "unknown",
            value=dict(report),
        )

    def publish_breaches(self, breaches: list[dict[str, Any]]) -> int:
        for breach in breaches:
            key = f"{breach.get('trading_day','')}:{breach.get('reason_code','')}:{breach.get('correlation_id','')}"
            self._producer.publish(
                topic="system.compliance.breach",
                key=key,
                value=dict(breach),
            )
        return len(breaches)

    def publish_audit_export(self, trading_day: str, records: list[dict[str, Any]]) -> int:
        for idx, record in enumerate(records):
            key = f"{trading_day}:{idx}"
            payload = {
                "trading_day": trading_day,
                "record": dict(record),
            }
            self._producer.publish(
                topic="system.compliance.audit_export",
                key=key,
                value=payload,
            )
        return len(records)
