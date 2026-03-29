"""
Canonical Layer 7: Capital Allocation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _bucket_1m(ts: datetime) -> datetime:
    parsed = _parse_ts(ts)
    return parsed.replace(second=0, microsecond=0)


def _clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


@dataclass(frozen=True)
class CapitalDecision:
    decision: str  # ALLOCATE | BLOCK
    reason: str
    index: str
    strategy_name: str
    variant_id: str
    signal: dict[str, Any]
    sized_signal: dict[str, Any] | None
    audit_event: dict[str, Any]


@dataclass(frozen=True)
class CapitalConfig:
    config_version: str
    total_capital_inr: float
    per_signal_base_pct: float
    max_total_exposure_pct: float
    per_strategy_max_pct: dict[str, float]
    per_index_max_pct: dict[str, float]
    min_allocation_inr: float
    max_allocation_inr: float
    risk_state_scaling: dict[str, float]
    drawdown_reduce_threshold_pct: float
    drawdown_multiplier: float
    consistency_boost_threshold: float
    consistency_multiplier: float
    max_perf_multiplier: float
    position_ttl_minutes: int


def default_layer7_config() -> dict[str, Any]:
    return {
        "config_version": "layer7.v1",
        "capital": {
            "total_capital_inr": 1000000.0,
            "per_signal_base_pct": 0.05,
            "max_total_exposure_pct": 0.70,
            "per_strategy_max_pct": {
                "derivatives_aware": 0.30,
                "gamma_breakout": 0.20,
            },
            "per_index_max_pct": {
                "NIFTY50": 0.40,
                "BANKNIFTY": 0.40,
                "FINNIFTY": 0.25,
                "SENSEX": 0.30,
            },
            "min_allocation_inr": 10000.0,
            "max_allocation_inr": 100000.0,
            "position_ttl_minutes": 30,
        },
        "performance_scaling": {
            "drawdown_reduce_threshold_pct": 0.10,
            "drawdown_multiplier": 0.60,
            "consistency_boost_threshold": 0.70,
            "consistency_multiplier": 1.20,
            "max_perf_multiplier": 1.35,
        },
        "risk_state_scaling": {
            "NORMAL": 1.00,
            "REDUCED": 0.70,
            "HALTED": 0.00,
        },
    }


class CapitalConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer7_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer7_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> CapitalConfig:
        cap = self._raw["capital"]
        perf = self._raw["performance_scaling"]
        return CapitalConfig(
            config_version=str(self._raw.get("config_version", "layer7.unknown")),
            total_capital_inr=float(cap["total_capital_inr"]),
            per_signal_base_pct=float(cap["per_signal_base_pct"]),
            max_total_exposure_pct=float(cap["max_total_exposure_pct"]),
            per_strategy_max_pct={str(k): float(v) for k, v in cap.get("per_strategy_max_pct", {}).items()},
            per_index_max_pct={str(k): float(v) for k, v in cap.get("per_index_max_pct", {}).items()},
            min_allocation_inr=float(cap["min_allocation_inr"]),
            max_allocation_inr=float(cap["max_allocation_inr"]),
            risk_state_scaling={str(k): float(v) for k, v in self._raw.get("risk_state_scaling", {}).items()},
            drawdown_reduce_threshold_pct=float(perf["drawdown_reduce_threshold_pct"]),
            drawdown_multiplier=float(perf["drawdown_multiplier"]),
            consistency_boost_threshold=float(perf["consistency_boost_threshold"]),
            consistency_multiplier=float(perf["consistency_multiplier"]),
            max_perf_multiplier=float(perf["max_perf_multiplier"]),
            position_ttl_minutes=int(cap["position_ttl_minutes"]),
        )

    def _validate(self, config: dict[str, Any]) -> None:
        if not isinstance(config, dict):
            raise ValueError("layer7 config must be object")
        cap = config.get("capital", {})
        if float(cap.get("total_capital_inr", 0.0)) <= 0:
            raise ValueError("capital.total_capital_inr must be > 0")
        if float(cap.get("per_signal_base_pct", 0.0)) <= 0 or float(cap.get("per_signal_base_pct", 0.0)) > 1:
            raise ValueError("capital.per_signal_base_pct must be in (0,1]")
        if float(cap.get("max_total_exposure_pct", 0.0)) <= 0 or float(cap.get("max_total_exposure_pct", 0.0)) > 1:
            raise ValueError("capital.max_total_exposure_pct must be in (0,1]")
        if float(cap.get("min_allocation_inr", 0.0)) <= 0:
            raise ValueError("capital.min_allocation_inr must be > 0")
        if float(cap.get("max_allocation_inr", 0.0)) < float(cap.get("min_allocation_inr", 0.0)):
            raise ValueError("capital.max_allocation_inr must be >= min_allocation_inr")
        if int(cap.get("position_ttl_minutes", 0)) <= 0:
            raise ValueError("capital.position_ttl_minutes must be > 0")


@dataclass(frozen=True)
class _ExposureEntry:
    ts: datetime
    index: str
    strategy_name: str
    amount: float


class CapitalAllocator:
    """
    Layer 7 stateful sizing engine.

    Input streams:
    - signal_validated (Layer 6 output)
    - performance_update (optional performance state)
    - risk_state (optional global risk mode)

    Output:
    - CapitalDecision with sized signal (for Layer 8) or block reason.
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = CapitalConfigManager(config)
        self._perf_state: dict[str, dict[str, float]] = {}
        self._risk_state: str = "NORMAL"
        self._exposure_entries: list[_ExposureEntry] = []

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.parsed.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> list[CapitalDecision]:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip()
        if not index and stream == "signal_validated":
            return []

        if stream == "performance_update":
            self._apply_performance_update(payload)
            return []
        if stream == "risk_state":
            self._apply_risk_state(payload)
            return []
        if stream == "position_closed":
            self._release_exposure(payload)
            return []
        if stream != "signal_validated":
            return []

        return [self._allocate(index=index, signal=payload)]

    def _allocate(self, index: str, signal: dict[str, Any]) -> CapitalDecision:
        cfg = self._cfg_mgr.parsed
        ts = _parse_ts(signal.get("timestamp"))
        self._prune_exposure(now=ts, ttl_minutes=cfg.position_ttl_minutes)

        strategy = str(signal.get("strategy_name", "")).strip()
        variant = str(signal.get("variant_id", "")).strip() or "v1"
        confidence = float(signal.get("confidence_score", 0.0) or 0.0)

        risk_multiplier = cfg.risk_state_scaling.get(self._risk_state.upper(), 1.0)
        if risk_multiplier <= 0:
            return self._block(index, strategy, variant, signal, "risk_state.halted", cfg.config_version)

        base = cfg.total_capital_inr * cfg.per_signal_base_pct
        confidence_multiplier = _clip(confidence, 0.0, 1.0)
        perf_multiplier = self._performance_multiplier(cfg, strategy)
        final_multiplier = _clip(risk_multiplier * confidence_multiplier * perf_multiplier, 0.0, cfg.max_perf_multiplier)
        raw_amount = base * final_multiplier
        allocation = _clip(raw_amount, cfg.min_allocation_inr, cfg.max_allocation_inr)

        if allocation <= 0:
            return self._block(index, strategy, variant, signal, "allocation.zero", cfg.config_version)

        current_total = self._current_total_exposure()
        if (current_total + allocation) > (cfg.total_capital_inr * cfg.max_total_exposure_pct):
            return self._block(index, strategy, variant, signal, "cap.total_exposure", cfg.config_version)

        strategy_cap_pct = cfg.per_strategy_max_pct.get(strategy, cfg.max_total_exposure_pct)
        strategy_exposure = self._current_strategy_exposure(strategy)
        if (strategy_exposure + allocation) > (cfg.total_capital_inr * strategy_cap_pct):
            return self._block(index, strategy, variant, signal, "cap.strategy_exposure", cfg.config_version)

        index_cap_pct = cfg.per_index_max_pct.get(index, cfg.max_total_exposure_pct)
        index_exposure = self._current_index_exposure(index)
        if (index_exposure + allocation) > (cfg.total_capital_inr * index_cap_pct):
            return self._block(index, strategy, variant, signal, "cap.index_exposure", cfg.config_version)

        self._exposure_entries.append(
            _ExposureEntry(ts=ts, index=index, strategy_name=strategy, amount=allocation)
        )
        sized = dict(signal)
        sized["capital"] = {
            "allocated_inr": round(allocation, 2),
            "base_inr": round(base, 2),
            "risk_multiplier": round(risk_multiplier, 4),
            "confidence_multiplier": round(confidence_multiplier, 4),
            "performance_multiplier": round(perf_multiplier, 4),
            "final_multiplier": round(final_multiplier, 4),
            "config_version": cfg.config_version,
            "exposure_snapshot": {
                "total_after": round(current_total + allocation, 2),
                "strategy_after": round(strategy_exposure + allocation, 2),
                "index_after": round(index_exposure + allocation, 2),
            },
        }
        audit = {
            "timestamp": signal.get("timestamp"),
            "index": index,
            "strategy_name": strategy,
            "variant_id": variant,
            "decision": "ALLOCATE",
            "reason": "allocation.ok",
            "allocated_inr": round(allocation, 2),
            "config_version": cfg.config_version,
        }
        return CapitalDecision(
            decision="ALLOCATE",
            reason="allocation.ok",
            index=index,
            strategy_name=strategy,
            variant_id=variant,
            signal=signal,
            sized_signal=sized,
            audit_event=audit,
        )

    def _block(
        self,
        index: str,
        strategy: str,
        variant: str,
        signal: dict[str, Any],
        reason: str,
        cfg_version: str,
    ) -> CapitalDecision:
        audit = {
            "timestamp": signal.get("timestamp"),
            "index": index,
            "strategy_name": strategy,
            "variant_id": variant,
            "decision": "BLOCK",
            "reason": reason,
            "config_version": cfg_version,
        }
        return CapitalDecision(
            decision="BLOCK",
            reason=reason,
            index=index,
            strategy_name=strategy,
            variant_id=variant,
            signal=signal,
            sized_signal=None,
            audit_event=audit,
        )

    def _apply_performance_update(self, payload: dict[str, Any]) -> None:
        strategy = str(payload.get("strategy_name", "")).strip()
        if not strategy:
            return
        self._perf_state[strategy] = {
            "drawdown_pct": float(payload.get("drawdown_pct", 0.0) or 0.0),
            "consistency_score": float(payload.get("consistency_score", 0.0) or 0.0),
        }

    def _apply_risk_state(self, payload: dict[str, Any]) -> None:
        state = str(payload.get("state", "NORMAL")).upper()
        self._risk_state = state

    def _release_exposure(self, payload: dict[str, Any]) -> None:
        strategy = str(payload.get("strategy_name", "")).strip()
        index = str(payload.get("index", "")).strip()
        amount = float(payload.get("released_inr", 0.0) or 0.0)
        if not strategy or not index or amount <= 0:
            return
        # Deterministic release: remove from newest matching entries first.
        remaining = amount
        updated: list[_ExposureEntry] = []
        for row in reversed(self._exposure_entries):
            if remaining <= 0:
                updated.append(row)
                continue
            if row.strategy_name == strategy and row.index == index:
                if row.amount <= remaining:
                    remaining -= row.amount
                    continue
                updated.append(
                    _ExposureEntry(
                        ts=row.ts,
                        index=row.index,
                        strategy_name=row.strategy_name,
                        amount=row.amount - remaining,
                    )
                )
                remaining = 0
            else:
                updated.append(row)
        self._exposure_entries = list(reversed(updated))

    def _performance_multiplier(self, cfg: CapitalConfig, strategy: str) -> float:
        state = self._perf_state.get(strategy, {"drawdown_pct": 0.0, "consistency_score": 0.0})
        drawdown = float(state.get("drawdown_pct", 0.0))
        consistency = float(state.get("consistency_score", 0.0))
        m = 1.0
        if drawdown >= cfg.drawdown_reduce_threshold_pct:
            m *= cfg.drawdown_multiplier
        if consistency >= cfg.consistency_boost_threshold:
            m *= cfg.consistency_multiplier
        return _clip(m, 0.0, cfg.max_perf_multiplier)

    def _prune_exposure(self, now: datetime, ttl_minutes: int) -> None:
        cutoff = now - timedelta(minutes=ttl_minutes)
        self._exposure_entries = [x for x in self._exposure_entries if x.ts >= cutoff]

    def _current_total_exposure(self) -> float:
        return sum(x.amount for x in self._exposure_entries)

    def _current_strategy_exposure(self, strategy_name: str) -> float:
        return sum(x.amount for x in self._exposure_entries if x.strategy_name == strategy_name)

    def _current_index_exposure(self, index: str) -> float:
        return sum(x.amount for x in self._exposure_entries if x.index == index)


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out

