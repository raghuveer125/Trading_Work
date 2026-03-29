"""
Canonical Layer 9: Paper -> Live Graduation Gate.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _state_key(strategy_name: str, variant_id: str) -> tuple[str, str]:
    return (strategy_name.strip(), (variant_id.strip() or "v1"))


@dataclass(frozen=True)
class GraduationMetrics:
    win_rate: float
    drawdown: float
    slippage: float
    fill_rate: float
    total_trades: int
    active_days: int


@dataclass(frozen=True)
class GraduationDecision:
    index: str
    strategy_name: str
    variant_id: str
    previous_state: str
    new_state: str
    decision: str  # ALLOW_LIVE | KEEP_PAPER | ROLLBACK_TO_PAPER | SUSPEND
    timestamp: datetime
    metrics: GraduationMetrics
    reasons: tuple[str, ...]
    lifecycle_event: dict[str, Any]
    audit_event: dict[str, Any]


@dataclass(frozen=True)
class GraduationConfig:
    config_version: str
    min_trades: int
    min_days_active: int
    min_win_rate: float
    max_drawdown: float
    max_slippage: float
    min_fill_rate: float
    stability_windows_required: int
    require_shadow_passed: bool
    live_min_win_rate: float
    live_max_drawdown: float
    suspend_drawdown: float


def default_layer9_config() -> dict[str, Any]:
    return {
        "config_version": "layer9.v1",
        "promotion": {
            "min_trades": 30,
            "min_days_active": 10,
            "min_win_rate": 0.50,
            "max_drawdown": 0.25,
            "max_slippage": 0.005,
            "min_fill_rate": 0.95,
            "stability_windows_required": 2,
            "require_shadow_passed": True,
        },
        "regression": {
            "live_min_win_rate": 0.45,
            "live_max_drawdown": 0.30,
            "suspend_drawdown": 0.40,
        },
    }


class GraduationConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer9_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer9_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> GraduationConfig:
        p = self._raw["promotion"]
        r = self._raw["regression"]
        return GraduationConfig(
            config_version=str(self._raw.get("config_version", "layer9.unknown")),
            min_trades=int(p["min_trades"]),
            min_days_active=int(p["min_days_active"]),
            min_win_rate=float(p["min_win_rate"]),
            max_drawdown=float(p["max_drawdown"]),
            max_slippage=float(p["max_slippage"]),
            min_fill_rate=float(p["min_fill_rate"]),
            stability_windows_required=int(p["stability_windows_required"]),
            require_shadow_passed=bool(p["require_shadow_passed"]),
            live_min_win_rate=float(r["live_min_win_rate"]),
            live_max_drawdown=float(r["live_max_drawdown"]),
            suspend_drawdown=float(r["suspend_drawdown"]),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if not isinstance(cfg, dict):
            raise ValueError("layer9 config must be object")
        p = cfg["promotion"]
        if int(p["min_trades"]) < 1:
            raise ValueError("promotion.min_trades must be >= 1")
        if int(p["min_days_active"]) < 1:
            raise ValueError("promotion.min_days_active must be >= 1")
        if float(p["min_win_rate"]) < 0 or float(p["min_win_rate"]) > 1:
            raise ValueError("promotion.min_win_rate must be 0..1")
        if float(p["max_drawdown"]) < 0 or float(p["max_drawdown"]) > 1:
            raise ValueError("promotion.max_drawdown must be 0..1")
        if float(p["max_slippage"]) < 0:
            raise ValueError("promotion.max_slippage must be >= 0")
        if float(p["min_fill_rate"]) < 0 or float(p["min_fill_rate"]) > 1:
            raise ValueError("promotion.min_fill_rate must be 0..1")
        if int(p["stability_windows_required"]) < 1:
            raise ValueError("promotion.stability_windows_required must be >= 1")


@dataclass
class _TrackState:
    state: str = "PAPER"
    stability_windows: int = 0
    shadow_passed: bool = False
    metrics: GraduationMetrics = field(
        default_factory=lambda: GraduationMetrics(
            win_rate=0.0,
            drawdown=0.0,
            slippage=0.0,
            fill_rate=0.0,
            total_trades=0,
            active_days=0,
        )
    )
    seen_days: set[str] = field(default_factory=set)


class GraduationGate:
    """
    Per (strategy, variant) graduation state machine.
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = GraduationConfigManager(config)
        self._state: dict[tuple[str, str], _TrackState] = {}

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> list[GraduationDecision]:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip()
        if stream == "shadow_report":
            self._on_shadow_report(payload)
            return []
        if stream == "signal_risk_validated":
            self._on_activity(payload)
            return []
        if stream != "performance_update":
            return []
        if not index:
            return []
        decision = self._evaluate(index=index, payload=payload)
        return [decision]

    def _on_shadow_report(self, payload: dict[str, Any]) -> None:
        strategy = str(payload.get("strategy_name", "")).strip()
        variant = str(payload.get("variant_id", "v1")).strip()
        if not strategy:
            return
        key = _state_key(strategy, variant)
        st = self._state.setdefault(key, _TrackState())
        st.shadow_passed = bool(payload.get("passed", False))

    def _on_activity(self, payload: dict[str, Any]) -> None:
        strategy = str(payload.get("strategy_name", "")).strip()
        variant = str(payload.get("variant_id", "v1")).strip()
        ts_value = payload.get("timestamp")
        if not strategy or ts_value is None:
            return
        day_key = _parse_ts(ts_value).date().isoformat()
        key = _state_key(strategy, variant)
        st = self._state.setdefault(key, _TrackState())
        st.seen_days.add(day_key)

    def _evaluate(self, index: str, payload: dict[str, Any]) -> GraduationDecision:
        cfg = self._cfg_mgr.parsed
        strategy = str(payload.get("strategy_name", "")).strip()
        variant = str(payload.get("variant_id", "v1")).strip()
        key = _state_key(strategy, variant)
        st = self._state.setdefault(key, _TrackState())

        ts = _parse_ts(payload.get("timestamp"))
        day_key = ts.date().isoformat()
        st.seen_days.add(day_key)

        metrics = GraduationMetrics(
            win_rate=float(payload.get("win_rate", st.metrics.win_rate)),
            drawdown=float(payload.get("drawdown", st.metrics.drawdown)),
            slippage=float(payload.get("avg_slippage", st.metrics.slippage)),
            fill_rate=float(payload.get("fill_rate", st.metrics.fill_rate)),
            total_trades=int(payload.get("total_trades", st.metrics.total_trades)),
            active_days=int(payload.get("active_days", len(st.seen_days))),
        )
        st.metrics = metrics
        previous = st.state
        reasons: list[str] = []

        if st.state == "LIVE":
            if metrics.drawdown >= cfg.suspend_drawdown:
                st.state = "SUSPENDED"
                decision = "SUSPEND"
                reasons.append("REGRESSION_SUSPEND_DRAWDOWN")
            elif metrics.drawdown > cfg.live_max_drawdown or metrics.win_rate < cfg.live_min_win_rate:
                st.state = "PAPER"
                st.stability_windows = 0
                decision = "ROLLBACK_TO_PAPER"
                reasons.append("REGRESSION_ROLLBACK")
            else:
                decision = "ALLOW_LIVE"
                reasons.append("LIVE_STABLE")
        elif st.state == "SUSPENDED":
            decision = "SUSPEND"
            reasons.append("STATE_SUSPENDED")
        else:
            eligible, elig_reasons = self._eligible_for_promotion(cfg, st)
            reasons.extend(elig_reasons)
            if eligible:
                st.stability_windows += 1
                if st.state == "PAPER":
                    st.state = "CANDIDATE"
                if st.stability_windows >= cfg.stability_windows_required:
                    st.state = "LIVE"
                    decision = "ALLOW_LIVE"
                    reasons.append("PROMOTION_APPROVED")
                else:
                    decision = "KEEP_PAPER"
                    reasons.append("STABILITY_IN_PROGRESS")
            else:
                st.stability_windows = 0
                if st.state == "CANDIDATE":
                    st.state = "PAPER"
                decision = "KEEP_PAPER"

        lifecycle = {
            "timestamp": ts.isoformat(),
            "strategy_name": strategy,
            "variant_id": variant,
            "previous_state": previous,
            "new_state": st.state,
            "decision": decision,
            "metrics": {
                "win_rate": metrics.win_rate,
                "drawdown": metrics.drawdown,
                "slippage": metrics.slippage,
                "fill_rate": metrics.fill_rate,
                "total_trades": metrics.total_trades,
                "active_days": metrics.active_days,
            },
            "reason": list(sorted(set(reasons))),
            "config_version": cfg.config_version,
            "index": index,
        }
        audit = dict(lifecycle)
        return GraduationDecision(
            index=index,
            strategy_name=strategy,
            variant_id=variant,
            previous_state=previous,
            new_state=st.state,
            decision=decision,
            timestamp=ts,
            metrics=metrics,
            reasons=tuple(sorted(set(reasons))),
            lifecycle_event=lifecycle,
            audit_event=audit,
        )

    def _eligible_for_promotion(self, cfg: GraduationConfig, st: _TrackState) -> tuple[bool, list[str]]:
        m = st.metrics
        reasons: list[str] = []
        ok = True
        if m.total_trades >= cfg.min_trades:
            reasons.append("MIN_TRADES_MET")
        else:
            ok = False
            reasons.append("MIN_TRADES_NOT_MET")
        if m.active_days >= cfg.min_days_active:
            reasons.append("MIN_DAYS_MET")
        else:
            ok = False
            reasons.append("MIN_DAYS_NOT_MET")
        if m.win_rate >= cfg.min_win_rate:
            reasons.append("WIN_RATE_GOOD")
        else:
            ok = False
            reasons.append("WIN_RATE_LOW")
        if m.drawdown <= cfg.max_drawdown:
            reasons.append("DRAWDOWN_OK")
        else:
            ok = False
            reasons.append("DRAWDOWN_HIGH")
        if m.slippage <= cfg.max_slippage:
            reasons.append("SLIPPAGE_OK")
        else:
            ok = False
            reasons.append("SLIPPAGE_HIGH")
        if m.fill_rate >= cfg.min_fill_rate:
            reasons.append("FILL_RATE_OK")
        else:
            ok = False
            reasons.append("FILL_RATE_LOW")
        if cfg.require_shadow_passed:
            if st.shadow_passed:
                reasons.append("SHADOW_PASS")
            else:
                ok = False
                reasons.append("SHADOW_NOT_PASSED")
        return ok, reasons


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out

