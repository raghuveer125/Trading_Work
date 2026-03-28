"""
Canonical Layer 2 service: validates ingested market snapshots before downstream use.
"""
from __future__ import annotations

from dataclasses import fields, is_dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from bdts.ingestion.models import (
    FuturesSnapshot,
    OptionChainSnapshot,
    OptionContractSnapshot,
    QuoteSnapshot,
    VIXSnapshot,
)
from bdts.validation.models import ValidationIssue, ValidationReport


class ValidationService:
    """
    Layer 2 validation rules:
    - Schema check
    - Zero-price reject
    - Stale timestamp reject
    """

    def __init__(self, max_staleness_seconds: int = 30) -> None:
        if max_staleness_seconds < 1:
            raise ValueError("max_staleness_seconds must be >= 1")
        self._max_staleness = timedelta(seconds=max_staleness_seconds)

    def validate(self, payload: Any, now: datetime | None = None) -> ValidationReport:
        timestamp_now = now or datetime.now(timezone.utc)
        issues: list[ValidationIssue] = []

        issues.extend(self._validate_schema(payload))
        issues.extend(self._validate_zero_price(payload))
        issues.extend(self._validate_stale_timestamp(payload, timestamp_now))

        return ValidationReport(
            passed=len(issues) == 0,
            issues=tuple(issues),
            validated_at=timestamp_now,
            payload_type=type(payload).__name__,
            payload=payload,
        )

    def _validate_schema(self, payload: Any) -> list[ValidationIssue]:
        if not is_dataclass(payload):
            return [
                ValidationIssue(
                    code="schema.invalid_type",
                    field="payload",
                    message="payload must be a dataclass snapshot",
                )
            ]

        issues: list[ValidationIssue] = []
        for f in fields(payload):
            value = getattr(payload, f.name)
            if value is None:
                issues.append(
                    ValidationIssue(
                        code="schema.missing_field",
                        field=f.name,
                        message=f"required field '{f.name}' is missing",
                    )
                )
                continue

            if isinstance(value, str) and not value.strip():
                issues.append(
                    ValidationIssue(
                        code="schema.blank_field",
                        field=f.name,
                        message=f"required string field '{f.name}' is blank",
                    )
                )
        return issues

    def _validate_zero_price(self, payload: Any) -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []

        if isinstance(payload, QuoteSnapshot):
            if payload.ltp <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="ltp", message="ltp must be > 0"))
            if payload.bid <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="bid", message="bid must be > 0"))
            if payload.ask <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="ask", message="ask must be > 0"))

        elif isinstance(payload, VIXSnapshot):
            if payload.value <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="value", message="vix must be > 0"))

        elif isinstance(payload, FuturesSnapshot):
            if payload.ltp <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="ltp", message="futures ltp must be > 0"))

        elif isinstance(payload, OptionContractSnapshot):
            if payload.ltp <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="ltp", message="option ltp must be > 0"))
            if payload.strike <= 0:
                issues.append(ValidationIssue(code="price.zero_or_negative", field="strike", message="strike must be > 0"))

        elif isinstance(payload, OptionChainSnapshot):
            if len(payload.contracts) == 0:
                issues.append(
                    ValidationIssue(
                        code="schema.empty_contracts",
                        field="contracts",
                        message="option chain must contain at least one contract",
                    )
                )
            for idx, contract in enumerate(payload.contracts):
                contract_issues = self._validate_zero_price(contract)
                issues.extend(
                    ValidationIssue(
                        code=i.code,
                        field=f"contracts[{idx}].{i.field}" if i.field else f"contracts[{idx}]",
                        message=i.message,
                    )
                    for i in contract_issues
                )
        return issues

    def _validate_stale_timestamp(self, payload: Any, now: datetime) -> list[ValidationIssue]:
        ts = getattr(payload, "timestamp", None)
        if not isinstance(ts, datetime):
            return [
                ValidationIssue(
                    code="schema.invalid_timestamp",
                    field="timestamp",
                    message="timestamp must be a datetime",
                )
            ]

        if ts.tzinfo is None:
            return [
                ValidationIssue(
                    code="schema.invalid_timestamp",
                    field="timestamp",
                    message="timestamp must be timezone-aware",
                )
            ]

        if now - ts > self._max_staleness:
            return [
                ValidationIssue(
                    code="timestamp.stale",
                    field="timestamp",
                    message=f"payload older than {int(self._max_staleness.total_seconds())}s",
                )
            ]
        return []
