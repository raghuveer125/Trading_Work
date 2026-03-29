"""
Canonical Layer 17: Observability service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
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


@dataclass(frozen=True)
class ObservabilityConfig:
    config_version: str
    health_degraded_stale_seconds: int
    health_down_stale_seconds: int
    warn_error_rate: float
    critical_error_rate: float
    warn_queue_lag: float
    critical_queue_lag: float
    throttle_info_seconds: int
    throttle_warning_seconds: int
    throttle_critical_seconds: int
    dedupe_ttl_seconds: int


@dataclass(frozen=True)
class ObservabilityResult:
    metrics_events: tuple[dict[str, Any], ...]
    health_events: tuple[dict[str, Any], ...]
    alert_events: tuple[dict[str, Any], ...]


def default_layer17_config() -> dict[str, Any]:
    return {
        "config_version": "layer17.v1",
        "health": {
            "degraded_stale_seconds": 30,
            "down_stale_seconds": 90,
        },
        "alerts": {
            "warn_error_rate": 0.05,
            "critical_error_rate": 0.20,
            "warn_queue_lag": 1000.0,
            "critical_queue_lag": 5000.0,
            "throttle_info_seconds": 60,
            "throttle_warning_seconds": 30,
            "throttle_critical_seconds": 10,
            "dedupe_ttl_seconds": 120,
        },
    }


class ObservabilityConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer17_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer17_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> ObservabilityConfig:
        health = self._raw["health"]
        alerts = self._raw["alerts"]
        return ObservabilityConfig(
            config_version=str(self._raw.get("config_version", "layer17.unknown")),
            health_degraded_stale_seconds=int(health["degraded_stale_seconds"]),
            health_down_stale_seconds=int(health["down_stale_seconds"]),
            warn_error_rate=float(alerts["warn_error_rate"]),
            critical_error_rate=float(alerts["critical_error_rate"]),
            warn_queue_lag=float(alerts["warn_queue_lag"]),
            critical_queue_lag=float(alerts["critical_queue_lag"]),
            throttle_info_seconds=int(alerts["throttle_info_seconds"]),
            throttle_warning_seconds=int(alerts["throttle_warning_seconds"]),
            throttle_critical_seconds=int(alerts["throttle_critical_seconds"]),
            dedupe_ttl_seconds=int(alerts["dedupe_ttl_seconds"]),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if int(cfg["health"]["degraded_stale_seconds"]) <= 0:
            raise ValueError("health.degraded_stale_seconds must be > 0")
        if int(cfg["health"]["down_stale_seconds"]) <= int(cfg["health"]["degraded_stale_seconds"]):
            raise ValueError("health.down_stale_seconds must be > degraded_stale_seconds")
        if float(cfg["alerts"]["warn_error_rate"]) < 0:
            raise ValueError("alerts.warn_error_rate must be >= 0")
        if float(cfg["alerts"]["critical_error_rate"]) < float(cfg["alerts"]["warn_error_rate"]):
            raise ValueError("alerts.critical_error_rate must be >= warn_error_rate")


class ObservabilityService:
    """
    Metrics + health + alerting with deterministic processing.
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = ObservabilityConfigManager(config)
        self._layer_state: dict[str, dict[str, Any]] = {}
        self._heartbeats: dict[str, datetime] = {}
        self._dependencies: dict[str, str] = {}
        self._last_alert_at: dict[str, datetime] = {}

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> ObservabilityResult:
        stream = str(event.get("stream", "")).strip().lower()
        payload = dict(event.get("payload", {}) or {})
        ts = _parse_ts(payload.get("timestamp", event.get("collected_at", datetime.now(timezone.utc))))
        metrics: list[dict[str, Any]] = []
        health: list[dict[str, Any]] = []
        alerts: list[dict[str, Any]] = []

        if stream == "metric":
            metric_event = self._ingest_metric(payload, ts)
            metrics.append(metric_event)
            alerts.extend(self._alerts_from_metrics(metric_event, ts))
        elif stream == "heartbeat":
            service_name = str(payload.get("service", "")).strip()
            if service_name:
                self._heartbeats[service_name] = ts
        elif stream == "dependency":
            dep = str(payload.get("dependency", "")).strip()
            status = str(payload.get("status", "UNKNOWN")).upper()
            if dep:
                self._dependencies[dep] = status

        health_event = self._build_health_event(ts)
        health.append(health_event)
        alerts.extend(self._alerts_from_health(health_event, ts))

        return ObservabilityResult(
            metrics_events=tuple(metrics),
            health_events=tuple(health),
            alert_events=tuple(alerts),
        )

    def _ingest_metric(self, payload: dict[str, Any], ts: datetime) -> dict[str, Any]:
        layer = str(payload.get("layer", "unknown")).strip().lower()
        latency = float(payload.get("latency_ms", 0.0) or 0.0)
        queue_lag = float(payload.get("queue_lag", 0.0) or 0.0)
        error = bool(payload.get("error", False))
        count = int(payload.get("count", 1) or 1)

        state = self._layer_state.setdefault(
            layer,
            {
                "first_ts": ts,
                "last_ts": ts,
                "events": 0,
                "errors": 0,
                "latency_total": 0.0,
                "queue_lag_last": 0.0,
                "queue_lag_max": 0.0,
            },
        )
        state["events"] += count
        state["errors"] += (1 if error else 0)
        state["latency_total"] += latency
        state["queue_lag_last"] = queue_lag
        state["queue_lag_max"] = max(float(state["queue_lag_max"]), queue_lag)
        if ts < state["first_ts"]:
            state["first_ts"] = ts
        if ts > state["last_ts"]:
            state["last_ts"] = ts

        duration_seconds = max((state["last_ts"] - state["first_ts"]).total_seconds(), 1.0)
        throughput_per_sec = float(state["events"]) / duration_seconds
        avg_latency = float(state["latency_total"]) / max(float(state["events"]), 1.0)
        error_rate = float(state["errors"]) / max(float(state["events"]), 1.0)

        return {
            "timestamp": ts.isoformat(),
            "layer": layer,
            "metrics": {
                "events_total": int(state["events"]),
                "errors_total": int(state["errors"]),
                "throughput_per_sec": throughput_per_sec,
                "latency_avg_ms": avg_latency,
                "error_rate": error_rate,
                "queue_lag": float(state["queue_lag_last"]),
                "queue_lag_max": float(state["queue_lag_max"]),
            },
            "config_version": self._cfg_mgr.parsed.config_version,
        }

    def _build_health_event(self, ts: datetime) -> dict[str, Any]:
        cfg = self._cfg_mgr.parsed

        status = "HEALTHY"
        reasons: list[str] = []

        for dep, dep_status in self._dependencies.items():
            if dep_status == "DOWN":
                status = "DOWN"
                reasons.append(f"dependency:{dep}:DOWN")
            elif dep_status == "DEGRADED" and status != "DOWN":
                status = "DEGRADED"
                reasons.append(f"dependency:{dep}:DEGRADED")

        for service_name, hb_ts in self._heartbeats.items():
            stale_seconds = (ts - hb_ts).total_seconds()
            if stale_seconds > cfg.health_down_stale_seconds:
                status = "DOWN"
                reasons.append(f"heartbeat:{service_name}:STALE_DOWN")
            elif stale_seconds > cfg.health_degraded_stale_seconds and status != "DOWN":
                status = "DEGRADED"
                reasons.append(f"heartbeat:{service_name}:STALE_DEGRADED")

        return {
            "timestamp": ts.isoformat(),
            "status": status,
            "reasons": reasons,
            "services_seen": sorted(self._heartbeats.keys()),
            "dependencies": dict(self._dependencies),
            "config_version": cfg.config_version,
        }

    def _alerts_from_metrics(self, metric_event: dict[str, Any], ts: datetime) -> list[dict[str, Any]]:
        cfg = self._cfg_mgr.parsed
        layer = str(metric_event.get("layer", "unknown"))
        metrics = dict(metric_event.get("metrics", {}) or {})
        alerts: list[dict[str, Any]] = []

        error_rate = float(metrics.get("error_rate", 0.0))
        queue_lag = float(metrics.get("queue_lag", 0.0))

        if error_rate >= cfg.critical_error_rate:
            alert = self._build_alert(
                ts=ts,
                severity="CRITICAL",
                code="ERROR_RATE_CRITICAL",
                message=f"Layer {layer} error rate {error_rate:.4f} >= {cfg.critical_error_rate:.4f}",
                dedupe_key=f"ERROR_RATE_CRITICAL:{layer}",
            )
            if alert:
                alerts.append(alert)
        elif error_rate >= cfg.warn_error_rate:
            alert = self._build_alert(
                ts=ts,
                severity="WARNING",
                code="ERROR_RATE_WARNING",
                message=f"Layer {layer} error rate {error_rate:.4f} >= {cfg.warn_error_rate:.4f}",
                dedupe_key=f"ERROR_RATE_WARNING:{layer}",
            )
            if alert:
                alerts.append(alert)

        if queue_lag >= cfg.critical_queue_lag:
            alert = self._build_alert(
                ts=ts,
                severity="CRITICAL",
                code="QUEUE_LAG_CRITICAL",
                message=f"Layer {layer} queue lag {queue_lag:.2f} >= {cfg.critical_queue_lag:.2f}",
                dedupe_key=f"QUEUE_LAG_CRITICAL:{layer}",
            )
            if alert:
                alerts.append(alert)
        elif queue_lag >= cfg.warn_queue_lag:
            alert = self._build_alert(
                ts=ts,
                severity="WARNING",
                code="QUEUE_LAG_WARNING",
                message=f"Layer {layer} queue lag {queue_lag:.2f} >= {cfg.warn_queue_lag:.2f}",
                dedupe_key=f"QUEUE_LAG_WARNING:{layer}",
            )
            if alert:
                alerts.append(alert)

        return alerts

    def _alerts_from_health(self, health_event: dict[str, Any], ts: datetime) -> list[dict[str, Any]]:
        status = str(health_event.get("status", "HEALTHY")).upper()
        alerts: list[dict[str, Any]] = []
        if status == "DOWN":
            alert = self._build_alert(
                ts=ts,
                severity="CRITICAL",
                code="HEALTH_DOWN",
                message="System health is DOWN",
                dedupe_key="HEALTH_DOWN",
            )
            if alert:
                alerts.append(alert)
        elif status == "DEGRADED":
            alert = self._build_alert(
                ts=ts,
                severity="WARNING",
                code="HEALTH_DEGRADED",
                message="System health is DEGRADED",
                dedupe_key="HEALTH_DEGRADED",
            )
            if alert:
                alerts.append(alert)
        return alerts

    def _build_alert(
        self,
        ts: datetime,
        severity: str,
        code: str,
        message: str,
        dedupe_key: str,
    ) -> dict[str, Any] | None:
        cfg = self._cfg_mgr.parsed
        now = ts
        last = self._last_alert_at.get(dedupe_key)
        throttle_seconds = {
            "INFO": cfg.throttle_info_seconds,
            "WARNING": cfg.throttle_warning_seconds,
            "CRITICAL": cfg.throttle_critical_seconds,
        }[severity]

        if last is not None:
            elapsed = (now - last).total_seconds()
            if elapsed < min(throttle_seconds, cfg.dedupe_ttl_seconds):
                return None
        self._last_alert_at[dedupe_key] = now
        return {
            "timestamp": now.isoformat(),
            "severity": severity,
            "code": code,
            "message": message,
            "dedupe_key": _hash(dedupe_key),
            "config_version": cfg.config_version,
        }


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    result = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result
