"""
Validation result models for canonical Layer 2 (Data Validation Service).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    message: str
    field: str = ""


@dataclass(frozen=True)
class ValidationReport:
    passed: bool
    issues: tuple[ValidationIssue, ...] = field(default_factory=tuple)
    validated_at: datetime | None = None
    payload_type: str = ""
    payload: Any = None

    @property
    def primary_reason(self) -> str:
        if self.passed or not self.issues:
            return ""
        return self.issues[0].code
