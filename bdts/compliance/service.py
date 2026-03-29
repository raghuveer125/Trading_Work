"""
Canonical Layer 16: Compliance / Reporting service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timezone
import hashlib
import json
from typing import Any


def _parse_ts(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        ts = value / 1000.0 if value > 10_000_000_000 else float(value)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    raise ValueError("invalid timestamp")


def _in_time_window(ts: datetime, start_hhmm: str, end_hhmm: str) -> bool:
    start_h, start_m = (int(x) for x in start_hhmm.split(":", 1))
    end_h, end_m = (int(x) for x in end_hhmm.split(":", 1))
    start = time(start_h, start_m)
    end = time(end_h, end_m)
    value = ts.timetz().replace(tzinfo=None)
    return start <= value <= end


@dataclass(frozen=True)
class ComplianceConfig:
    config_version: str
    timezone: str
    trading_start: str
    trading_end: str
    enforce_window_for_execution: bool
    breach_on_missing_fields: bool
    breach_on_unapproved_execution: bool
    breach_on_reconciliation_high: bool
    schema_version: str


def default_layer16_config() -> dict[str, Any]:
    return {
        "config_version": "layer16.v1",
        "timezone": "Asia/Kolkata",
        "session": {
            "start": "09:15",
            "end": "15:30",
        },
        "breach_rules": {
            "enforce_window_for_execution": True,
            "breach_on_missing_fields": True,
            "breach_on_unapproved_execution": True,
            "breach_on_reconciliation_high": True,
        },
        "schema_version": "compliance.audit.v1",
    }


class ComplianceConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer16_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer16_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> ComplianceConfig:
        return ComplianceConfig(
            config_version=str(self._raw.get("config_version", "layer16.unknown")),
            timezone=str(self._raw.get("timezone", "Asia/Kolkata")),
            trading_start=str(self._raw["session"]["start"]),
            trading_end=str(self._raw["session"]["end"]),
            enforce_window_for_execution=bool(self._raw["breach_rules"]["enforce_window_for_execution"]),
            breach_on_missing_fields=bool(self._raw["breach_rules"]["breach_on_missing_fields"]),
            breach_on_unapproved_execution=bool(self._raw["breach_rules"]["breach_on_unapproved_execution"]),
            breach_on_reconciliation_high=bool(self._raw["breach_rules"]["breach_on_reconciliation_high"]),
            schema_version=str(self._raw.get("schema_version", "compliance.audit.unknown")),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if not isinstance(cfg, dict):
            raise ValueError("layer16 config must be object")
        if "session" not in cfg or "start" not in cfg["session"] or "end" not in cfg["session"]:
            raise ValueError("session.start/session.end required")
        _ = _in_time_window(datetime.now(timezone.utc), str(cfg["session"]["start"]), str(cfg["session"]["end"]))


class ComplianceService:
    """
    Read/process/report service for compliance outputs.
    """

    _MANDATORY_FIELDS = (
        "timestamp",
        "event_type",
        "entity_type",
        "entity_id",
        "decision",
        "reason_code",
        "correlation_id",
        "source_topic",
        "schema_version",
    )

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = ComplianceConfigManager(config)
        self._records_by_day: dict[str, list[dict[str, Any]]] = {}
        self._breaches_by_day: dict[str, list[dict[str, Any]]] = {}
        self._seen_event_ids: set[str] = set()
        self._finalized_reports: dict[str, dict[str, Any]] = {}
        self._finalized_exports: dict[str, list[dict[str, Any]]] = {}
        self._risk_approved_correlation_ids: set[str] = set()

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, source_topic: str, event: dict[str, Any]) -> dict[str, Any]:
        event_id = self._event_id(source_topic, event)
        if event_id in self._seen_event_ids:
            return {"accepted": False, "audit_record": None, "breaches": []}
        self._seen_event_ids.add(event_id)

        cfg = self._cfg_mgr.parsed
        record = self._to_audit_record(source_topic, event, cfg.schema_version)
        day_key = record["timestamp"][:10]
        self._records_by_day.setdefault(day_key, []).append(record)
        breaches = self._evaluate_breaches(record, cfg)
        if breaches:
            self._breaches_by_day.setdefault(day_key, []).extend(breaches)

        # Track risk-approved references.
        if source_topic.endswith(".signals.risk_validated"):
            corr = str(record.get("correlation_id", "")).strip()
            if corr:
                self._risk_approved_correlation_ids.add(corr)

        return {
            "accepted": True,
            "audit_record": record,
            "breaches": breaches,
        }

    def generate_daily_report(self, trading_day: str) -> dict[str, Any]:
        if trading_day in self._finalized_reports:
            return dict(self._finalized_reports[trading_day])

        cfg = self._cfg_mgr.parsed
        records = list(self._records_by_day.get(trading_day, []))
        breaches = list(self._breaches_by_day.get(trading_day, []))

        trades = [r for r in records if r["event_type"] in {"ORDER_FILLED", "ORDER_CLOSED", "EXECUTION"}]
        wins = sum(1 for r in trades if float(r.get("realized_pnl", 0.0) or 0.0) > 0)
        losses = sum(1 for r in trades if float(r.get("realized_pnl", 0.0) or 0.0) < 0)
        realized = sum(float(r.get("realized_pnl", 0.0) or 0.0) for r in records)
        unrealized = sum(float(r.get("unrealized_pnl", 0.0) or 0.0) for r in records)
        kill_switch_triggers = sum(1 for r in records if r["reason_code"] == "KILL_SWITCH")
        manual_interventions = sum(
            1
            for r in records
            if r["event_type"] in {"PAUSE", "RESUME", "OVERRIDE", "MANUAL_ACTION"}
        )
        recon_breaches = sum(1 for r in breaches if r["reason_code"] == "RECONCILIATION_HIGH_UNRESOLVED")

        reason_counts: dict[str, int] = {}
        for b in breaches:
            code = str(b.get("reason_code", "UNKNOWN"))
            reason_counts[code] = reason_counts.get(code, 0) + 1

        generated_at = (
            max((r["timestamp"] for r in records), default=f"{trading_day}T00:00:00+00:00")
            if records
            else f"{trading_day}T00:00:00+00:00"
        )

        report = {
            "trading_day": trading_day,
            "timezone": cfg.timezone,
            "session_window": {"start": cfg.trading_start, "end": cfg.trading_end},
            "totals": {
                "trades": len(trades),
                "wins": wins,
                "losses": losses,
                "realized_pnl": realized,
                "unrealized_pnl": unrealized,
            },
            "risk_summary": {
                "kill_switch_triggers": kill_switch_triggers,
                "breach_count": len(breaches),
                "breach_reason_counts": reason_counts,
            },
            "operations_summary": {
                "manual_interventions": manual_interventions,
                "reconciliation_high_unresolved": recon_breaches,
            },
            "generated_at": generated_at,
            "config_version": cfg.config_version,
        }
        return report

    def export_audit(self, trading_day: str) -> list[dict[str, Any]]:
        if trading_day in self._finalized_exports:
            return [dict(x) for x in self._finalized_exports[trading_day]]
        return [dict(x) for x in self._records_by_day.get(trading_day, [])]

    def finalize_day(self, trading_day: str) -> dict[str, Any]:
        if trading_day not in self._finalized_reports:
            self._finalized_reports[trading_day] = self.generate_daily_report(trading_day)
            self._finalized_exports[trading_day] = self.export_audit(trading_day)
        return dict(self._finalized_reports[trading_day])

    def append_correction(self, trading_day: str, reason: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        correction = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "event_type": "CORRECTION",
            "entity_type": "REPORT",
            "entity_id": trading_day,
            "strategy_name": "",
            "variant_id": "",
            "decision": "APPEND",
            "reason_code": reason,
            "correlation_id": f"correction:{trading_day}:{reason}",
            "source_topic": "system.compliance.audit_export",
            "schema_version": self._cfg_mgr.parsed.schema_version,
            "payload": dict(payload or {}),
        }
        self._records_by_day.setdefault(trading_day, []).append(correction)
        self._finalized_exports.pop(trading_day, None)
        self._finalized_reports.pop(trading_day, None)
        return correction

    def _to_audit_record(self, source_topic: str, event: dict[str, Any], schema_version: str) -> dict[str, Any]:
        payload = dict(event.get("payload", {}) or {})
        merged = dict(payload)
        for k, v in event.items():
            if k != "payload" and k not in merged:
                merged[k] = v

        ts_value = merged.get("timestamp", merged.get("collected_at", datetime.now(timezone.utc).isoformat()))
        ts = _parse_ts(ts_value).astimezone(timezone.utc).isoformat()
        rec = {
            "timestamp": ts,
            "event_type": str(merged.get("event_type", merged.get("stream", "UNKNOWN"))).upper(),
            "entity_type": str(merged.get("entity_type", "SYSTEM")).upper(),
            "entity_id": str(merged.get("entity_id", merged.get("order_id", merged.get("position_id", "")))),
            "strategy_name": str(merged.get("strategy_name", "")),
            "variant_id": str(merged.get("variant_id", "")),
            "decision": str(merged.get("decision", "OBSERVE")).upper(),
            "reason_code": str(merged.get("reason_code", merged.get("reason", "NA"))).upper(),
            "correlation_id": str(merged.get("correlation_id", merged.get("signal_id", merged.get("event_id", "")))),
            "source_topic": source_topic,
            "schema_version": schema_version,
            "realized_pnl": float(merged.get("realized_pnl", 0.0) or 0.0),
            "unrealized_pnl": float(merged.get("unrealized_pnl", 0.0) or 0.0),
        }
        return rec

    def _evaluate_breaches(self, record: dict[str, Any], cfg: ComplianceConfig) -> list[dict[str, Any]]:
        breaches: list[dict[str, Any]] = []

        missing = [k for k in self._MANDATORY_FIELDS if not str(record.get(k, "")).strip()]
        if missing and cfg.breach_on_missing_fields:
            breaches.append(self._build_breach(record, "MISSING_MANDATORY_AUDIT_FIELD", f"missing fields: {','.join(missing)}"))

        ts = _parse_ts(record["timestamp"])
        if cfg.enforce_window_for_execution and record["event_type"] == "EXECUTION":
            if not _in_time_window(ts, cfg.trading_start, cfg.trading_end):
                breaches.append(self._build_breach(record, "OUTSIDE_TRADING_WINDOW", "execution outside allowed session window"))

        if cfg.breach_on_unapproved_execution and record["event_type"] == "EXECUTION":
            corr = record.get("correlation_id", "")
            if corr and corr not in self._risk_approved_correlation_ids:
                breaches.append(self._build_breach(record, "EXECUTION_WITHOUT_RISK_APPROVAL", "execution correlation not in risk-approved set"))

        if cfg.breach_on_reconciliation_high:
            is_recon = "reconciliation" in record["source_topic"]
            if is_recon and record["reason_code"] == "HIGH_UNRESOLVED":
                breaches.append(self._build_breach(record, "RECONCILIATION_HIGH_UNRESOLVED", "high severity reconciliation issue unresolved"))

        if record["reason_code"] in {"RISK_OVERRIDE", "EXPOSURE_OVERRIDE"}:
            breaches.append(self._build_breach(record, "RISK_OR_EXPOSURE_OVERRIDE", "manual override detected"))

        return breaches

    def _build_breach(self, record: dict[str, Any], reason_code: str, message: str) -> dict[str, Any]:
        return {
            "timestamp": record["timestamp"],
            "trading_day": record["timestamp"][:10],
            "reason_code": reason_code,
            "message": message,
            "correlation_id": record.get("correlation_id", ""),
            "source_topic": record["source_topic"],
            "event_type": record["event_type"],
            "entity_id": record["entity_id"],
            "severity": "HIGH" if reason_code in {"EXECUTION_WITHOUT_RISK_APPROVAL", "RECONCILIATION_HIGH_UNRESOLVED"} else "MEDIUM",
        }

    def _event_id(self, source_topic: str, event: dict[str, Any]) -> str:
        normalized = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
        return hashlib.sha256(f"{source_topic}|{normalized}".encode("utf-8")).hexdigest()


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    result = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result
