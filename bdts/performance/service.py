"""
Canonical Layer 18: Model / Strategy Performance Tracker.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _strategy_key(strategy: str, variant: str) -> tuple[str, str]:
    return (strategy.strip(), (variant.strip() or "v1"))


@dataclass(frozen=True)
class PerformanceConfig:
    config_version: str
    min_trades_for_check: int
    max_drawdown_warning: float
    max_drawdown_critical: float
    min_win_rate_warning: float
    min_win_rate_critical: float
    max_slippage_warning: float
    max_slippage_critical: float
    min_fill_rate_warning: float
    min_fill_rate_critical: float
    lookback_days: int


@dataclass(frozen=True)
class PerformanceSummary:
    trading_day: str
    strategy_name: str
    variant_id: str
    total_trades: int
    wins: int
    losses: int
    win_rate: float
    realized_pnl: float
    drawdown: float
    avg_slippage: float
    fill_rate: float
    degradation_level: str
    degradation_reasons: tuple[str, ...]
    config_version: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "trading_day": self.trading_day,
            "strategy_name": self.strategy_name,
            "variant_id": self.variant_id,
            "total_trades": self.total_trades,
            "wins": self.wins,
            "losses": self.losses,
            "win_rate": self.win_rate,
            "realized_pnl": self.realized_pnl,
            "drawdown": self.drawdown,
            "avg_slippage": self.avg_slippage,
            "fill_rate": self.fill_rate,
            "degradation_level": self.degradation_level,
            "degradation_reasons": list(self.degradation_reasons),
            "config_version": self.config_version,
        }


def default_layer18_config() -> dict[str, Any]:
    return {
        "config_version": "layer18.v1",
        "degradation": {
            "min_trades_for_check": 10,
            "max_drawdown_warning": 0.20,
            "max_drawdown_critical": 0.30,
            "min_win_rate_warning": 0.45,
            "min_win_rate_critical": 0.35,
            "max_slippage_warning": 0.005,
            "max_slippage_critical": 0.010,
            "min_fill_rate_warning": 0.92,
            "min_fill_rate_critical": 0.85,
            "lookback_days": 20,
        },
    }


class PerformanceConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer18_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer18_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> PerformanceConfig:
        d = self._raw["degradation"]
        return PerformanceConfig(
            config_version=str(self._raw.get("config_version", "layer18.unknown")),
            min_trades_for_check=int(d["min_trades_for_check"]),
            max_drawdown_warning=float(d["max_drawdown_warning"]),
            max_drawdown_critical=float(d["max_drawdown_critical"]),
            min_win_rate_warning=float(d["min_win_rate_warning"]),
            min_win_rate_critical=float(d["min_win_rate_critical"]),
            max_slippage_warning=float(d["max_slippage_warning"]),
            max_slippage_critical=float(d["max_slippage_critical"]),
            min_fill_rate_warning=float(d["min_fill_rate_warning"]),
            min_fill_rate_critical=float(d["min_fill_rate_critical"]),
            lookback_days=int(d["lookback_days"]),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        d = cfg["degradation"]
        if int(d["min_trades_for_check"]) < 1:
            raise ValueError("degradation.min_trades_for_check must be >= 1")
        if float(d["max_drawdown_critical"]) < float(d["max_drawdown_warning"]):
            raise ValueError("max_drawdown_critical must be >= max_drawdown_warning")
        if float(d["min_win_rate_critical"]) > float(d["min_win_rate_warning"]):
            raise ValueError("min_win_rate_critical must be <= min_win_rate_warning")
        if float(d["max_slippage_critical"]) < float(d["max_slippage_warning"]):
            raise ValueError("max_slippage_critical must be >= max_slippage_warning")
        if float(d["min_fill_rate_critical"]) > float(d["min_fill_rate_warning"]):
            raise ValueError("min_fill_rate_critical must be <= min_fill_rate_warning")
        if int(d["lookback_days"]) < 1:
            raise ValueError("lookback_days must be >= 1")


class PerformanceTrackerService:
    """
    Tracks per strategy/variant daily metrics and emits degradation alerts.
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = PerformanceConfigManager(config)
        self._daily_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._seen_event_ids: set[str] = set()

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> dict[str, Any]:
        stream = str(event.get("stream", "")).strip().lower()
        if stream not in {"trade_result", "execution", "performance_update"}:
            return {"accepted": False, "summary": None, "alerts": []}

        payload = dict(event.get("payload", {}) or {})
        strategy = str(payload.get("strategy_name", "")).strip()
        variant = str(payload.get("variant_id", "v1")).strip()
        ts = _parse_ts(payload.get("timestamp", datetime.now(timezone.utc)))
        trading_day = ts.date().isoformat()
        if not strategy:
            return {"accepted": False, "summary": None, "alerts": []}

        event_id = self._event_id(event)
        if event_id in self._seen_event_ids:
            summary = self.generate_summary(trading_day, strategy, variant)
            return {"accepted": False, "summary": summary, "alerts": []}
        self._seen_event_ids.add(event_id)

        key = (trading_day, strategy, variant)
        bucket = self._daily_by_key.setdefault(
            key,
            {
                "realized_pnl": 0.0,
                "wins": 0,
                "losses": 0,
                "total_trades": 0,
                "slippage_sum": 0.0,
                "fill_rate_sum": 0.0,
                "fills_count": 0,
                "peak_equity": 0.0,
                "equity": 0.0,
                "max_drawdown": 0.0,
            },
        )

        pnl = float(payload.get("realized_pnl", 0.0) or 0.0)
        slippage = float(payload.get("slippage", payload.get("avg_slippage", 0.0)) or 0.0)
        fill_rate = float(payload.get("fill_rate", 1.0) or 1.0)
        trade_closed = bool(payload.get("trade_closed", True))
        if trade_closed:
            bucket["total_trades"] += 1
            if pnl > 0:
                bucket["wins"] += 1
            elif pnl < 0:
                bucket["losses"] += 1
            bucket["realized_pnl"] += pnl
            bucket["equity"] += pnl
            bucket["peak_equity"] = max(float(bucket["peak_equity"]), float(bucket["equity"]))
            peak = float(bucket["peak_equity"])
            if peak > 0:
                dd = max(0.0, (peak - float(bucket["equity"])) / peak)
                bucket["max_drawdown"] = max(float(bucket["max_drawdown"]), dd)
        bucket["slippage_sum"] += max(0.0, slippage)
        bucket["fill_rate_sum"] += min(1.0, max(0.0, fill_rate))
        bucket["fills_count"] += 1

        summary = self.generate_summary(trading_day, strategy, variant)
        alerts = self._build_degradation_alerts(summary)
        return {"accepted": True, "summary": summary, "alerts": alerts}

    def generate_summary(self, trading_day: str, strategy_name: str, variant_id: str = "v1") -> dict[str, Any] | None:
        key = (trading_day, strategy_name, variant_id.strip() or "v1")
        bucket = self._daily_by_key.get(key)
        if bucket is None:
            return None
        total = int(bucket["total_trades"])
        wins = int(bucket["wins"])
        losses = int(bucket["losses"])
        win_rate = (wins / total) if total > 0 else 0.0
        avg_slippage = (float(bucket["slippage_sum"]) / max(int(bucket["fills_count"]), 1))
        fill_rate = (float(bucket["fill_rate_sum"]) / max(int(bucket["fills_count"]), 1))
        drawdown = float(bucket["max_drawdown"])
        reasons, level = self._evaluate_degradation(
            total_trades=total,
            win_rate=win_rate,
            drawdown=drawdown,
            avg_slippage=avg_slippage,
            fill_rate=fill_rate,
        )
        summary = PerformanceSummary(
            trading_day=trading_day,
            strategy_name=strategy_name,
            variant_id=variant_id.strip() or "v1",
            total_trades=total,
            wins=wins,
            losses=losses,
            win_rate=win_rate,
            realized_pnl=float(bucket["realized_pnl"]),
            drawdown=drawdown,
            avg_slippage=avg_slippage,
            fill_rate=fill_rate,
            degradation_level=level,
            degradation_reasons=tuple(reasons),
            config_version=self._cfg_mgr.parsed.config_version,
        )
        return summary.as_dict()

    def _evaluate_degradation(
        self,
        *,
        total_trades: int,
        win_rate: float,
        drawdown: float,
        avg_slippage: float,
        fill_rate: float,
    ) -> tuple[list[str], str]:
        cfg = self._cfg_mgr.parsed
        if total_trades < cfg.min_trades_for_check:
            return ([], "INFO")

        critical_reasons: list[str] = []
        warning_reasons: list[str] = []

        if drawdown >= cfg.max_drawdown_critical:
            critical_reasons.append("DRAWDOWN_CRITICAL")
        elif drawdown >= cfg.max_drawdown_warning:
            warning_reasons.append("DRAWDOWN_WARNING")

        if win_rate <= cfg.min_win_rate_critical:
            critical_reasons.append("WIN_RATE_CRITICAL")
        elif win_rate <= cfg.min_win_rate_warning:
            warning_reasons.append("WIN_RATE_WARNING")

        if avg_slippage >= cfg.max_slippage_critical:
            critical_reasons.append("SLIPPAGE_CRITICAL")
        elif avg_slippage >= cfg.max_slippage_warning:
            warning_reasons.append("SLIPPAGE_WARNING")

        if fill_rate <= cfg.min_fill_rate_critical:
            critical_reasons.append("FILL_RATE_CRITICAL")
        elif fill_rate <= cfg.min_fill_rate_warning:
            warning_reasons.append("FILL_RATE_WARNING")

        if critical_reasons:
            return (critical_reasons + warning_reasons, "CRITICAL")
        if warning_reasons:
            return (warning_reasons, "WARNING")
        return ([], "INFO")

    def _build_degradation_alerts(self, summary: dict[str, Any] | None) -> list[dict[str, Any]]:
        if summary is None:
            return []
        level = str(summary.get("degradation_level", "INFO"))
        reasons = list(summary.get("degradation_reasons", []))
        if level == "INFO" or not reasons:
            return []
        ts = datetime.now(timezone.utc).isoformat()
        return [
            {
                "timestamp": ts,
                "severity": level,
                "event_type": "STRATEGY_DEGRADATION",
                "strategy_name": summary.get("strategy_name", ""),
                "variant_id": summary.get("variant_id", ""),
                "trading_day": summary.get("trading_day", ""),
                "reasons": reasons,
                "summary": dict(summary),
                "config_version": self._cfg_mgr.parsed.config_version,
            }
        ]

    def _event_id(self, event: dict[str, Any]) -> str:
        normalized = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    result = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result
