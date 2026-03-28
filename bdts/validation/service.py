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

    def __init__(
        self,
        max_staleness_seconds: int = 30,
        max_spread_pct: float = 5.0,
        min_iv: float = 0.01,
        max_iv: float = 500.0,
        max_oi_change_ratio: float = 5.0,
        max_delta_abs: float = 1.2,
        max_gamma: float = 10.0,
        max_theta_abs: float = 10000.0,
        max_vega: float = 10000.0,
    ) -> None:
        if max_staleness_seconds < 1:
            raise ValueError("max_staleness_seconds must be >= 1")
        if max_spread_pct <= 0:
            raise ValueError("max_spread_pct must be > 0")
        if min_iv < 0 or max_iv <= min_iv:
            raise ValueError("invalid IV range configuration")
        if max_oi_change_ratio <= 0:
            raise ValueError("max_oi_change_ratio must be > 0")
        if max_delta_abs <= 0 or max_gamma <= 0 or max_theta_abs <= 0 or max_vega <= 0:
            raise ValueError("greek sanity thresholds must be > 0")
        self._max_staleness = timedelta(seconds=max_staleness_seconds)
        self._max_spread_pct = max_spread_pct
        self._min_iv = min_iv
        self._max_iv = max_iv
        self._max_oi_change_ratio = max_oi_change_ratio
        self._max_delta_abs = max_delta_abs
        self._max_gamma = max_gamma
        self._max_theta_abs = max_theta_abs
        self._max_vega = max_vega

    def validate(self, payload: Any, now: datetime | None = None) -> ValidationReport:
        timestamp_now = now or datetime.now(timezone.utc)
        issues: list[ValidationIssue] = []

        issues.extend(self._validate_schema(payload))
        issues.extend(self._validate_zero_price(payload))
        issues.extend(self._validate_market_sanity(payload))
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

    def _validate_market_sanity(self, payload: Any) -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []

        if isinstance(payload, QuoteSnapshot):
            if payload.ask < payload.bid:
                issues.append(
                    ValidationIssue(
                        code="sanity.crossed_market",
                        field="ask",
                        message="ask must be >= bid",
                    )
                )
            if payload.ltp > 0:
                spread_pct = ((payload.ask - payload.bid) / payload.ltp) * 100.0
                if spread_pct > self._max_spread_pct:
                    issues.append(
                        ValidationIssue(
                            code="sanity.wide_spread",
                            field="spread",
                            message=f"spread {spread_pct:.2f}% exceeds max {self._max_spread_pct:.2f}%",
                        )
                    )

        elif isinstance(payload, OptionContractSnapshot):
            if payload.iv < self._min_iv or payload.iv > self._max_iv:
                issues.append(
                    ValidationIssue(
                        code="sanity.iv_out_of_range",
                        field="iv",
                        message=f"iv must be in [{self._min_iv}, {self._max_iv}]",
                    )
                )
            if payload.oi < 0 or payload.volume < 0:
                issues.append(
                    ValidationIssue(
                        code="sanity.negative_oi_or_volume",
                        field="oi",
                        message="oi and volume must be >= 0",
                    )
                )
            dynamic_limit = max(int(payload.oi * self._max_oi_change_ratio), 1000)
            if abs(payload.oi_change) > dynamic_limit:
                issues.append(
                    ValidationIssue(
                        code="sanity.oi_change_outlier",
                        field="oi_change",
                        message=f"abs(oi_change) exceeds dynamic limit {dynamic_limit}",
                    )
                )
            if abs(payload.delta) > self._max_delta_abs:
                issues.append(
                    ValidationIssue(
                        code="sanity.delta_out_of_range",
                        field="delta",
                        message=f"abs(delta) must be <= {self._max_delta_abs}",
                    )
                )
            if payload.gamma < 0 or payload.gamma > self._max_gamma:
                issues.append(
                    ValidationIssue(
                        code="sanity.gamma_out_of_range",
                        field="gamma",
                        message=f"gamma must be in [0, {self._max_gamma}]",
                    )
                )
            if abs(payload.theta) > self._max_theta_abs:
                issues.append(
                    ValidationIssue(
                        code="sanity.theta_out_of_range",
                        field="theta",
                        message=f"abs(theta) must be <= {self._max_theta_abs}",
                    )
                )
            if payload.vega < 0 or payload.vega > self._max_vega:
                issues.append(
                    ValidationIssue(
                        code="sanity.vega_out_of_range",
                        field="vega",
                        message=f"vega must be in [0, {self._max_vega}]",
                    )
                )

        elif isinstance(payload, OptionChainSnapshot):
            for idx, contract in enumerate(payload.contracts):
                contract_issues = self._validate_market_sanity(contract)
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
