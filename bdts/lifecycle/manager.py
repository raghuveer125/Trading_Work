"""
Canonical Layer 6: Strategy Lifecycle Manager.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _bucket_1m(ts: datetime) -> datetime:
    parsed = _parse_ts(ts)
    return parsed.replace(second=0, microsecond=0)


def _hash_signal_id(index: str, signal: dict[str, Any]) -> str:
    text = "|".join(
        [
            index,
            str(signal.get("strategy_name", "")),
            str(signal.get("variant_id", "")),
            str(signal.get("symbol", "")),
            str(signal.get("strike", "")),
            str(signal.get("option_type", "")),
            str(signal.get("signal_type", "")),
            str(signal.get("timestamp", "")),
        ]
    )
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class LifecycleDecision:
    signal_id: str
    decision: str  # ALLOW | BLOCK | SHADOW
    reason: str
    index: str
    signal: dict[str, Any]
    audit_event: dict[str, Any]


@dataclass(frozen=True)
class StrategyState:
    state: str  # ENABLED | PAUSED | DISABLED | SHADOW | COOLDOWN
    cooldown_until: datetime | None = None


@dataclass(frozen=True)
class LifecycleConfig:
    config_version: str
    suppress_lower_conflict: bool
    default_state: str
    rate_limit_per_minute: int
    max_active_signals: int
    active_signal_ttl_minutes: int
    dynamic_risk: dict[str, Any]
    rollout: dict[str, Any]
    states: dict[tuple[str, str], StrategyState]


def default_layer6_config() -> dict[str, Any]:
    return {
        "config_version": "layer6.v1",
        "default_state": "ENABLED",
        "suppress_lower_conflict": True,
        "limits": {
            "rate_limit_per_minute": 4,
            "max_active_signals": 20,
            "active_signal_ttl_minutes": 15,
        },
        "dynamic_risk_gating": {
            "enabled": True,
            "pcr_extreme_high": 1.8,
            "pcr_extreme_low": 0.5,
            "gamma_unstable_abs_gex": 50000.0,
            "block_on_oi_spike": False,
        },
        "rollout": {
            "allowed_indices": [],
            "allowed_symbols": [],
            "allowed_time_window": {"start": "09:15", "end": "15:30"},
        },
        "states": [],
    }


class LifecycleConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer6_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer6_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> LifecycleConfig:
        limits = self._raw["limits"]
        states_map: dict[tuple[str, str], StrategyState] = {}
        for row in self._raw.get("states", []):
            strategy = str(row.get("strategy_name", "")).strip()
            variant = str(row.get("variant_id", "")).strip() or "*"
            state = str(row.get("state", "ENABLED")).upper()
            cooldown_until = row.get("cooldown_until")
            until_dt = _parse_ts(cooldown_until) if cooldown_until else None
            if strategy:
                states_map[(strategy, variant)] = StrategyState(state=state, cooldown_until=until_dt)
        return LifecycleConfig(
            config_version=str(self._raw.get("config_version", "layer6.unknown")),
            suppress_lower_conflict=bool(self._raw.get("suppress_lower_conflict", True)),
            default_state=str(self._raw.get("default_state", "ENABLED")).upper(),
            rate_limit_per_minute=int(limits.get("rate_limit_per_minute", 4)),
            max_active_signals=int(limits.get("max_active_signals", 20)),
            active_signal_ttl_minutes=int(limits.get("active_signal_ttl_minutes", 15)),
            dynamic_risk=dict(self._raw.get("dynamic_risk_gating", {})),
            rollout=dict(self._raw.get("rollout", {})),
            states=states_map,
        )

    def _validate(self, config: dict[str, Any]) -> None:
        if not isinstance(config, dict):
            raise ValueError("layer6 config must be object")
        limits = config.get("limits", {})
        if int(limits.get("rate_limit_per_minute", 1)) < 0:
            raise ValueError("limits.rate_limit_per_minute must be >= 0")
        if int(limits.get("max_active_signals", 1)) < 0:
            raise ValueError("limits.max_active_signals must be >= 0")
        if int(limits.get("active_signal_ttl_minutes", 1)) <= 0:
            raise ValueError("limits.active_signal_ttl_minutes must be > 0")
        if str(config.get("default_state", "ENABLED")).upper() not in {"ENABLED", "PAUSED", "DISABLED", "SHADOW", "COOLDOWN"}:
            raise ValueError("default_state invalid")


@dataclass(frozen=True)
class _ActiveSignal:
    ts: datetime
    confidence: float


class StrategyLifecycleManager:
    """
    Stateful governance layer:
    - input: market.<index>.signals.raw + optional oi_feature risk context
    - output: lifecycle decisions for validated/audit publishing
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = LifecycleConfigManager(config)
        self._risk_by_index_bucket: dict[tuple[str, datetime], dict[str, Any]] = {}
        self._rate_counter: dict[tuple[str, str, datetime], int] = {}
        self._active: dict[tuple[str, str], list[_ActiveSignal]] = {}
        self._minute_conflicts: dict[tuple[str, datetime, str, float, str], tuple[str, float]] = {}

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> list[LifecycleDecision]:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip()
        if not index:
            return []

        if stream in {"oi_feature", "market_oi_feature"}:
            bucket = _bucket_1m(payload.get("timestamp", event.get("collected_at")))
            self._risk_by_index_bucket[(index, bucket)] = payload
            return []

        if stream not in {"signal_raw", "market_signal_raw"}:
            return []

        signal = payload
        return [self._decide(index=index, signal=signal)]

    def _decide(self, index: str, signal: dict[str, Any]) -> LifecycleDecision:
        parsed = self._cfg_mgr.parsed
        signal_ts = _parse_ts(signal.get("timestamp"))
        signal_bucket = _bucket_1m(signal_ts)
        strategy = str(signal.get("strategy_name", "")).strip()
        variant = str(signal.get("variant_id", "")).strip() or "*"
        signal_type = str(signal.get("signal_type", "")).upper()
        symbol = str(signal.get("symbol", ""))
        strike = float(signal.get("strike", 0.0) or 0.0)
        option_type = str(signal.get("option_type", "")).upper()
        confidence = float(signal.get("confidence_score", 0.0) or 0.0)
        signal_id = _hash_signal_id(index=index, signal=signal)

        state = self._resolve_state(parsed, strategy, variant, now=signal_ts)
        if state in {"DISABLED", "PAUSED", "COOLDOWN"}:
            return self._build_decision(signal_id, index, signal, "BLOCK", f"state.{state.lower()}", parsed.config_version)
        if not self._in_rollout_scope(parsed, index, symbol, signal_ts):
            return self._build_decision(signal_id, index, signal, "BLOCK", "rollout.out_of_scope", parsed.config_version)
        if not self._passes_rate_limit(parsed, strategy, variant, signal_bucket):
            return self._build_decision(signal_id, index, signal, "BLOCK", "limit.rate_per_minute", parsed.config_version)
        if not self._passes_active_limit(parsed, strategy, variant, signal_ts):
            return self._build_decision(signal_id, index, signal, "BLOCK", "limit.max_active_signals", parsed.config_version)
        risk_block_reason = self._dynamic_risk_block_reason(parsed, index, signal_bucket)
        if risk_block_reason is not None:
            return self._build_decision(signal_id, index, signal, "BLOCK", risk_block_reason, parsed.config_version)

        conflict_reason = self._conflict_reason(parsed, signal_bucket, symbol, strike, option_type, signal_type, confidence)
        if conflict_reason is not None:
            return self._build_decision(signal_id, index, signal, "BLOCK", conflict_reason, parsed.config_version)

        if state == "SHADOW":
            return self._build_decision(signal_id, index, signal, "SHADOW", "state.shadow", parsed.config_version)

        self._mark_allowed(
            strategy=strategy,
            variant=variant,
            bucket=signal_bucket,
            ts=signal_ts,
            confidence=confidence,
            symbol=symbol,
            strike=strike,
            option_type=option_type,
            signal_type=signal_type,
        )
        return self._build_decision(signal_id, index, signal, "ALLOW", "state.enabled", parsed.config_version)

    def _resolve_state(self, cfg: LifecycleConfig, strategy: str, variant: str, now: datetime) -> str:
        exact = cfg.states.get((strategy, variant))
        wildcard = cfg.states.get((strategy, "*"))
        chosen = exact or wildcard
        if chosen is None:
            return cfg.default_state
        if chosen.state == "COOLDOWN" and chosen.cooldown_until is not None and now >= chosen.cooldown_until:
            return "ENABLED"
        return chosen.state

    def _in_rollout_scope(self, cfg: LifecycleConfig, index: str, symbol: str, ts: datetime) -> bool:
        rollout = cfg.rollout
        allowed_indices = {str(x) for x in rollout.get("allowed_indices", []) if str(x)}
        if allowed_indices and index not in allowed_indices:
            return False
        allowed_symbols = {str(x) for x in rollout.get("allowed_symbols", []) if str(x)}
        if allowed_symbols and symbol not in allowed_symbols:
            return False
        window = rollout.get("allowed_time_window", {}) or {}
        start = str(window.get("start", "00:00"))
        end = str(window.get("end", "23:59"))
        hhmm = f"{ts.hour:02d}:{ts.minute:02d}"
        return start <= hhmm <= end

    def _passes_rate_limit(self, cfg: LifecycleConfig, strategy: str, variant: str, bucket: datetime) -> bool:
        if cfg.rate_limit_per_minute <= 0:
            return True
        key = (strategy, variant, bucket)
        return self._rate_counter.get(key, 0) < cfg.rate_limit_per_minute

    def _passes_active_limit(self, cfg: LifecycleConfig, strategy: str, variant: str, now: datetime) -> bool:
        if cfg.max_active_signals <= 0:
            return True
        key = (strategy, variant)
        rows = self._active.get(key, [])
        cutoff = now - timedelta(minutes=cfg.active_signal_ttl_minutes)
        rows = [r for r in rows if r.ts >= cutoff]
        self._active[key] = rows
        return len(rows) < cfg.max_active_signals

    def _dynamic_risk_block_reason(self, cfg: LifecycleConfig, index: str, bucket: datetime) -> str | None:
        risk = cfg.dynamic_risk
        if not bool(risk.get("enabled", False)):
            return None
        snapshot = self._risk_by_index_bucket.get((index, bucket))
        if not snapshot:
            return None

        pcr = snapshot.get("pcr_oi")
        if pcr is not None:
            pcr_val = float(pcr)
            if pcr_val >= float(risk.get("pcr_extreme_high", 9999)):
                return "risk.pcr_extreme_high"
            if pcr_val <= float(risk.get("pcr_extreme_low", -9999)):
                return "risk.pcr_extreme_low"

        gex = snapshot.get("gamma_exposure")
        if gex is not None and abs(float(gex)) >= float(risk.get("gamma_unstable_abs_gex", 1e18)):
            return "risk.gamma_instability"

        if bool(risk.get("block_on_oi_spike", False)):
            sigs = {str(x).upper() for x in snapshot.get("signals", [])}
            if "OI_SPIKE" in sigs:
                return "risk.oi_spike"
        return None

    def _conflict_reason(
        self,
        cfg: LifecycleConfig,
        bucket: datetime,
        symbol: str,
        strike: float,
        option_type: str,
        signal_type: str,
        confidence: float,
    ) -> str | None:
        key = (bucket, symbol, strike, option_type)
        current = self._minute_conflicts.get(key)
        if current is None:
            return None
        prev_type, prev_conf = current
        if prev_type == signal_type:
            return None
        if cfg.suppress_lower_conflict and confidence <= prev_conf:
            return "conflict.lower_confidence_suppressed"
        return None

    def _mark_allowed(
        self,
        strategy: str,
        variant: str,
        bucket: datetime,
        ts: datetime,
        confidence: float,
        symbol: str,
        strike: float,
        option_type: str,
        signal_type: str,
    ) -> None:
        rate_key = (strategy, variant, bucket)
        self._rate_counter[rate_key] = self._rate_counter.get(rate_key, 0) + 1
        active_key = (strategy, variant)
        rows = self._active.setdefault(active_key, [])
        rows.append(_ActiveSignal(ts=ts, confidence=confidence))
        conflict_key = (bucket, symbol, strike, option_type)
        current = self._minute_conflicts.get(conflict_key)
        if current is None or confidence >= current[1]:
            self._minute_conflicts[conflict_key] = (signal_type, confidence)

    def _build_decision(
        self,
        signal_id: str,
        index: str,
        signal: dict[str, Any],
        decision: str,
        reason: str,
        config_version: str,
    ) -> LifecycleDecision:
        audit = {
            "signal_id": signal_id,
            "strategy_name": signal.get("strategy_name"),
            "variant_id": signal.get("variant_id"),
            "decision": decision,
            "reason": reason,
            "timestamp": signal.get("timestamp"),
            "index": index,
            "config_version": config_version,
            "confidence_score": signal.get("confidence_score"),
            "signal_type": signal.get("signal_type"),
            "symbol": signal.get("symbol"),
            "strike": signal.get("strike"),
            "option_type": signal.get("option_type"),
        }
        return LifecycleDecision(
            signal_id=signal_id,
            decision=decision,
            reason=reason,
            index=index,
            signal=signal,
            audit_event=audit,
        )


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out
