"""
Canonical Layer 8: Risk Engine.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from bdts.runtime.mode import current_run_mode


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _bucket_1m(ts: datetime) -> datetime:
    parsed = _parse_ts(ts)
    return parsed.replace(second=0, microsecond=0)


@dataclass(frozen=True)
class RiskDecision:
    decision: str  # PASS | BLOCK
    reasons: tuple[str, ...]
    index: str
    signal: dict[str, Any]
    approved_signal: dict[str, Any] | None
    breach_event: dict[str, Any] | None
    audit_event: dict[str, Any]


@dataclass(frozen=True)
class RiskConfig:
    config_version: str
    min_confidence: float
    max_signal_age_seconds: int
    max_capital_per_trade_inr: float
    total_capital_inr: float
    max_total_exposure_pct: float
    max_index_exposure_pct: dict[str, float]
    max_open_trades_per_strategy: int
    strategy_cooldown_seconds: int
    max_strategy_drawdown_pct: float
    max_overlap_positions: int
    max_overlap_exposure_inr: float
    daily_loss_limit_inr: float
    volatility_guard: dict[str, Any]
    position_ttl_minutes: int


def default_layer8_config() -> dict[str, Any]:
    return {
        "config_version": "layer8.v1",
        "signal": {
            "min_confidence": 0.55,
            "max_signal_age_seconds": 120,
            "max_capital_per_trade_inr": 150000.0,
        },
        "portfolio": {
            "total_capital_inr": 1000000.0,
            "max_total_exposure_pct": 0.70,
            "max_index_exposure_pct": {
                "NIFTY50": 0.40,
                "BANKNIFTY": 0.40,
                "FINNIFTY": 0.30,
                "SENSEX": 0.30,
            },
        },
        "strategy": {
            "max_open_trades_per_strategy": 4,
            "cooldown_seconds": 60,
            "max_drawdown_pct": 0.20,
        },
        "overlap": {
            "max_positions_same_key": 1,
            "max_exposure_same_key_inr": 150000.0,
        },
        "guards": {
            "daily_loss_limit_inr": 5000.0,
            "volatility": {
                "enabled": True,
                "pcr_extreme_high": 1.8,
                "pcr_extreme_low": 0.5,
                "gamma_unstable_abs_gex": 50000.0,
                "block_on_oi_spike": False,
            },
        },
        "state": {
            "position_ttl_minutes": 30,
        },
    }


class RiskConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer8_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer8_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> RiskConfig:
        s = self._raw["signal"]
        p = self._raw["portfolio"]
        st = self._raw["strategy"]
        o = self._raw["overlap"]
        g = self._raw["guards"]
        state = self._raw["state"]
        return RiskConfig(
            config_version=str(self._raw.get("config_version", "layer8.unknown")),
            min_confidence=float(s["min_confidence"]),
            max_signal_age_seconds=int(s["max_signal_age_seconds"]),
            max_capital_per_trade_inr=float(s["max_capital_per_trade_inr"]),
            total_capital_inr=float(p["total_capital_inr"]),
            max_total_exposure_pct=float(p["max_total_exposure_pct"]),
            max_index_exposure_pct={str(k): float(v) for k, v in p.get("max_index_exposure_pct", {}).items()},
            max_open_trades_per_strategy=int(st["max_open_trades_per_strategy"]),
            strategy_cooldown_seconds=int(st["cooldown_seconds"]),
            max_strategy_drawdown_pct=float(st["max_drawdown_pct"]),
            max_overlap_positions=int(o["max_positions_same_key"]),
            max_overlap_exposure_inr=float(o["max_exposure_same_key_inr"]),
            daily_loss_limit_inr=float(g["daily_loss_limit_inr"]),
            volatility_guard=dict(g["volatility"]),
            position_ttl_minutes=int(state["position_ttl_minutes"]),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if not isinstance(cfg, dict):
            raise ValueError("layer8 config must be object")
        if float(cfg["signal"]["min_confidence"]) < 0 or float(cfg["signal"]["min_confidence"]) > 1:
            raise ValueError("signal.min_confidence must be 0..1")
        if int(cfg["signal"]["max_signal_age_seconds"]) <= 0:
            raise ValueError("signal.max_signal_age_seconds must be > 0")
        if float(cfg["signal"]["max_capital_per_trade_inr"]) <= 0:
            raise ValueError("signal.max_capital_per_trade_inr must be > 0")
        if float(cfg["portfolio"]["total_capital_inr"]) <= 0:
            raise ValueError("portfolio.total_capital_inr must be > 0")
        if int(cfg["state"]["position_ttl_minutes"]) <= 0:
            raise ValueError("state.position_ttl_minutes must be > 0")


@dataclass(frozen=True)
class _OpenPosition:
    ts: datetime
    index: str
    strategy_name: str
    strike: float
    option_type: str
    signal_type: str
    expiry: str
    capital: float


class RiskEngine:
    """
    Input:
    - signal_sized
    - oi_feature (for volatility guards)
    - pnl_update (for daily loss kill-switch)
    - performance_update (for strategy drawdown state)
    - position_closed (release)

    Output:
    - RiskDecision PASS or BLOCK
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = RiskConfigManager(config)
        self._risk_snapshot_by_bucket: dict[tuple[str, datetime], dict[str, Any]] = {}
        self._strategy_perf: dict[str, dict[str, float]] = {}
        self._kill_switch_active = False
        self._kill_switch_reason = ""
        self._open_positions: list[_OpenPosition] = []
        self._last_approved_by_strategy: dict[str, datetime] = {}

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def process_event(self, event: dict[str, Any]) -> list[RiskDecision]:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip()

        if stream in {"oi_feature", "market_oi_feature"} and index:
            bucket = _bucket_1m(payload.get("timestamp", event.get("collected_at")))
            self._risk_snapshot_by_bucket[(index, bucket)] = payload
            return []
        if stream == "pnl_update":
            self._on_pnl_update(payload)
            return []
        if stream == "kill_switch":
            self._kill_switch_active = bool(payload.get("active", False))
            self._kill_switch_reason = str(payload.get("reason", "KILL_SWITCH")).strip() or "KILL_SWITCH"
            return []
        if stream == "performance_update":
            self._on_performance_update(payload)
            return []
        if stream == "position_closed":
            self._on_position_closed(payload)
            return []
        if stream != "signal_sized":
            return []
        if not index:
            return []
        return [self._evaluate(index=index, signal=payload)]

    def _evaluate(self, index: str, signal: dict[str, Any]) -> RiskDecision:
        cfg = self._cfg_mgr.parsed
        ts = _parse_ts(signal.get("timestamp"))
        self._prune_open_positions(ts, cfg.position_ttl_minutes)

        reasons: list[str] = []
        strategy = str(signal.get("strategy_name", "")).strip()
        variant = str(signal.get("variant_id", "")).strip() or "v1"
        confidence = float(signal.get("confidence_score", 0.0) or 0.0)
        capital = float(((signal.get("capital") or {}).get("allocated_inr")) or signal.get("allocated_capital", 0.0) or 0.0)
        strike = float(signal.get("strike", 0.0) or 0.0)
        option_type = str(signal.get("option_type", "")).upper()
        signal_type = str(signal.get("signal_type", "")).upper()
        expiry = str(signal.get("expiry", "")).strip()

        if self._kill_switch_active:
            reasons.append("KILL_SWITCH_ACTIVE")
            if self._kill_switch_reason:
                reasons.append(self._kill_switch_reason)

        age = (self._evaluation_now(ts) - ts).total_seconds()
        if confidence < cfg.min_confidence:
            reasons.append("LOW_CONFIDENCE")
        if age > cfg.max_signal_age_seconds:
            reasons.append("STALE_SIGNAL")
        if capital <= 0:
            reasons.append("INVALID_ALLOCATION")
        if capital > cfg.max_capital_per_trade_inr:
            reasons.append("MAX_CAPITAL_PER_TRADE")

        # Strategy-level checks
        strategy_open = [x for x in self._open_positions if x.strategy_name == strategy]
        if len(strategy_open) >= cfg.max_open_trades_per_strategy:
            reasons.append("STRATEGY_MAX_TRADES")
        last = self._last_approved_by_strategy.get(strategy)
        if last is not None and (ts - last).total_seconds() < cfg.strategy_cooldown_seconds:
            reasons.append("STRATEGY_COOLDOWN")
        drawdown_pct = float(self._strategy_perf.get(strategy, {}).get("drawdown_pct", 0.0))
        if drawdown_pct >= cfg.max_strategy_drawdown_pct:
            reasons.append("STRATEGY_DRAWDOWN_LIMIT")

        # Portfolio-level checks
        total_exposure = sum(x.capital for x in self._open_positions)
        if total_exposure + capital > cfg.total_capital_inr * cfg.max_total_exposure_pct:
            reasons.append("TOTAL_EXPOSURE_LIMIT")
        idx_exposure = sum(x.capital for x in self._open_positions if x.index == index)
        idx_cap_pct = cfg.max_index_exposure_pct.get(index, cfg.max_total_exposure_pct)
        if idx_exposure + capital > cfg.total_capital_inr * idx_cap_pct:
            reasons.append("INDEX_EXPOSURE_LIMIT")

        # Position overlap checks
        same_key = [
            x
            for x in self._open_positions
            if x.index == index and x.strike == strike and x.option_type == option_type and x.signal_type == signal_type and x.expiry == expiry
        ]
        if len(same_key) >= cfg.max_overlap_positions:
            reasons.append("POSITION_OVERLAP")
        same_key_exposure = sum(x.capital for x in same_key)
        if same_key_exposure + capital > cfg.max_overlap_exposure_inr:
            reasons.append("OVERLAP_EXPOSURE_LIMIT")

        # Volatility guards (Layer 4b integration)
        vg_reason = self._volatility_guard_reason(cfg, index, ts)
        if vg_reason is not None:
            reasons.append(vg_reason)

        reasons = sorted(set(reasons))
        if reasons:
            breach = {
                "timestamp": signal.get("timestamp"),
                "index": index,
                "strategy_name": strategy,
                "variant_id": variant,
                "decision": "BLOCKED",
                "reason": reasons,
                "config_version": cfg.config_version,
            }
            audit = dict(breach)
            return RiskDecision(
                decision="BLOCK",
                reasons=tuple(reasons),
                index=index,
                signal=signal,
                approved_signal=None,
                breach_event=breach,
                audit_event=audit,
            )

        self._open_positions.append(
            _OpenPosition(
                ts=ts,
                index=index,
                strategy_name=strategy,
                strike=strike,
                option_type=option_type,
                signal_type=signal_type,
                expiry=expiry,
                capital=capital,
            )
        )
        self._last_approved_by_strategy[strategy] = ts
        approved = dict(signal)
        approved["risk_status"] = "APPROVED"
        approved["risk"] = {"status": "APPROVED", "config_version": cfg.config_version, "reasons": []}
        audit = {
            "timestamp": signal.get("timestamp"),
            "index": index,
            "strategy_name": strategy,
            "variant_id": variant,
            "decision": "PASS",
            "reason": ["APPROVED"],
            "config_version": cfg.config_version,
        }
        return RiskDecision(
            decision="PASS",
            reasons=(),
            index=index,
            signal=signal,
            approved_signal=approved,
            breach_event=None,
            audit_event=audit,
        )

    def _on_pnl_update(self, payload: dict[str, Any]) -> None:
        cfg = self._cfg_mgr.parsed
        pnl = float(payload.get("day_pnl_inr", 0.0) or 0.0)
        if pnl <= (-cfg.daily_loss_limit_inr):
            self._kill_switch_active = True
            self._kill_switch_reason = "DAILY_LOSS_LIMIT"

    def _on_performance_update(self, payload: dict[str, Any]) -> None:
        strategy = str(payload.get("strategy_name", "")).strip()
        if not strategy:
            return
        self._strategy_perf[strategy] = {"drawdown_pct": float(payload.get("drawdown_pct", 0.0) or 0.0)}

    def _on_position_closed(self, payload: dict[str, Any]) -> None:
        strategy = str(payload.get("strategy_name", "")).strip()
        index = str(payload.get("index", "")).strip()
        strike = float(payload.get("strike", 0.0) or 0.0)
        if not strategy or not index or strike <= 0:
            return
        self._open_positions = [x for x in self._open_positions if not (x.strategy_name == strategy and x.index == index and x.strike == strike)]

    def _prune_open_positions(self, now: datetime, ttl_minutes: int) -> None:
        cutoff = now - timedelta(minutes=ttl_minutes)
        self._open_positions = [x for x in self._open_positions if x.ts >= cutoff]

    def _volatility_guard_reason(self, cfg: RiskConfig, index: str, ts: datetime) -> str | None:
        vg = cfg.volatility_guard
        if not bool(vg.get("enabled", False)):
            return None
        snapshot = self._risk_snapshot_by_bucket.get((index, _bucket_1m(ts)))
        if not snapshot:
            return None
        pcr = snapshot.get("pcr_oi")
        if pcr is not None:
            pcr_val = float(pcr)
            if pcr_val >= float(vg.get("pcr_extreme_high", 9999.0)):
                return "PCR_EXTREME_HIGH"
            if pcr_val <= float(vg.get("pcr_extreme_low", -9999.0)):
                return "PCR_EXTREME_LOW"
        gex = snapshot.get("gamma_exposure")
        if gex is not None and abs(float(gex)) >= float(vg.get("gamma_unstable_abs_gex", 1e18)):
            return "GAMMA_INSTABILITY"
        if bool(vg.get("block_on_oi_spike", False)):
            signals = {str(x).upper() for x in snapshot.get("signals", [])}
            if "OI_SPIKE" in signals:
                return "OI_SPIKE"
        return None

    def _evaluation_now(self, ts: datetime) -> datetime:
        if current_run_mode() in {"REPLAY", "SIMULATION"}:
            return ts + timedelta(seconds=1)
        return datetime.now(timezone.utc)


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out
