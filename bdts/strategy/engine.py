"""
Canonical Layer 5: hardened, config-driven strategy engine.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import math
from typing import Any, Protocol

from bdts.strategy.config import (
    EngineDedupeConfig,
    StrategyConfigManager,
    StrategyDefinition,
    default_layer5_config,
)


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _bucket_1m(ts: datetime) -> datetime:
    parsed = _parse_ts(ts)
    return parsed.replace(second=0, microsecond=0)


def _clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def _normalize_signed(score: float) -> float:
    return _clip((score + 1.0) / 2.0, 0.0, 1.0)


@dataclass(frozen=True)
class MissingDataFlags:
    price_features_missing: bool
    oi_features_missing: bool


@dataclass(frozen=True)
class StrategySnapshot:
    timestamp: datetime
    index: str
    symbol: str
    strike: float
    option_type: str
    price_features: dict[str, Any]
    oi_features: dict[str, Any]
    distance_to_max_pain: float | None
    gamma_wall: float | None
    distance_to_gamma_wall: float | None
    missing_flags: MissingDataFlags


@dataclass(frozen=True)
class StrategySignal:
    timestamp: datetime
    strategy_name: str
    variant_id: str
    config_version: str
    symbol: str
    strike: float
    option_type: str
    signal_type: str
    confidence_score: float
    context: dict[str, Any]
    trace: dict[str, Any]
    tags: tuple[str, ...]


class StrategyPlugin(Protocol):
    name: str
    variant_id: str

    def analyze(self, snapshot: StrategySnapshot) -> StrategySignal | None: ...


def compute_max_pain_efficient(contracts: list[dict[str, Any]]) -> float | None:
    """
    O(n log n) max-pain by strike using prefix/suffix cumulative sums.
    """
    by_strike: dict[float, dict[str, float]] = {}
    for row in contracts:
        strike = float(row.get("strike", 0.0))
        if strike <= 0:
            continue
        slot = by_strike.setdefault(strike, {"ce": 0.0, "pe": 0.0})
        if "ce_oi" in row or "pe_oi" in row:
            slot["ce"] += float(row.get("ce_oi", 0.0))
            slot["pe"] += float(row.get("pe_oi", 0.0))
            continue
        side = str(row.get("option_type", row.get("side", ""))).upper()
        oi = float(row.get("oi", 0.0))
        if side == "CE":
            slot["ce"] += oi
        elif side == "PE":
            slot["pe"] += oi

    strikes = sorted(by_strike.keys())
    n = len(strikes)
    if n == 0:
        return None

    ce_prefix_oi = [0.0] * (n + 1)
    ce_prefix_weighted = [0.0] * (n + 1)
    for i, s in enumerate(strikes, start=1):
        ce = by_strike[s]["ce"]
        ce_prefix_oi[i] = ce_prefix_oi[i - 1] + ce
        ce_prefix_weighted[i] = ce_prefix_weighted[i - 1] + (ce * s)

    pe_suffix_oi = [0.0] * (n + 1)
    pe_suffix_weighted = [0.0] * (n + 1)
    for i in range(n - 1, -1, -1):
        s = strikes[i]
        pe = by_strike[s]["pe"]
        pe_suffix_oi[i] = pe_suffix_oi[i + 1] + pe
        pe_suffix_weighted[i] = pe_suffix_weighted[i + 1] + (pe * s)

    best_strike = strikes[0]
    best_pain = math.inf
    for i, s in enumerate(strikes):
        ce_loss_below = (s * ce_prefix_oi[i]) - ce_prefix_weighted[i]
        pe_loss_above = pe_suffix_weighted[i + 1] - (s * pe_suffix_oi[i + 1])
        pain = ce_loss_below + pe_loss_above
        if pain < best_pain:
            best_pain = pain
            best_strike = s
    return best_strike


class DerivativesAwareStrategy:
    name = "derivatives_aware"

    def __init__(
        self,
        variant_id: str,
        config_version: str,
        strategy_config: dict[str, Any],
        confidence_config: dict[str, Any],
    ) -> None:
        self.variant_id = variant_id
        self._cfgv = config_version
        self._scfg = strategy_config
        self._ccfg = confidence_config

    def analyze(self, snapshot: StrategySnapshot) -> StrategySignal | None:
        if snapshot.missing_flags.price_features_missing or snapshot.missing_flags.oi_features_missing:
            return None

        thresholds = dict(self._scfg.get("thresholds", {}))
        min_active = int(self._scfg.get("min_active_features", 2))
        min_conf = float(self._ccfg.get("min_confidence_score", 0.55))
        weights = dict(self._ccfg.get("weights", {}))

        component_scores = {
            "momentum": self._momentum(snapshot.price_features, thresholds),
            "oi": self._oi_signal_strength(snapshot.oi_features),
            "gamma": self._gamma_alignment(snapshot.oi_features, snapshot.distance_to_gamma_wall, thresholds),
            "mean_reversion": self._mean_reversion(snapshot.distance_to_max_pain, thresholds),
            "pcr": self._pcr_bias(snapshot.oi_features, thresholds),
        }
        active = sum(1 for v in component_scores.values() if abs(v) >= 0.2)
        if active < min_active:
            return None

        signed, normalized = _weighted_scores(component_scores, weights)
        if normalized < min_conf:
            return None

        direction = "BUY" if signed >= 0 else "SELL"
        tags, rules = self._tag_and_rules(snapshot, direction, thresholds, component_scores)
        trace = {
            "inputs": {
                "rsi": _extract_indicator(snapshot.price_features, "rsi_14", "rsi"),
                "ema_trend": _ema_trend(snapshot.price_features),
                "pcr": float(snapshot.oi_features.get("pcr_oi", 0.0) or 0.0),
                "gamma_wall": snapshot.gamma_wall,
                "distance_to_max_pain": snapshot.distance_to_max_pain,
                "distance_to_gamma_wall": snapshot.distance_to_gamma_wall,
            },
            "rules_triggered": rules,
            "scores": {
                "momentum_score": round(_normalize_signed(component_scores["momentum"]), 4),
                "oi_score": round(_normalize_signed(component_scores["oi"]), 4),
                "gamma_score": round(_normalize_signed(component_scores["gamma"]), 4),
                "mean_reversion_score": round(_normalize_signed(component_scores["mean_reversion"]), 4),
                "pcr_score": round(_normalize_signed(component_scores["pcr"]), 4),
            },
            "final_confidence": round(normalized, 4),
        }

        return StrategySignal(
            timestamp=snapshot.timestamp,
            strategy_name=self.name,
            variant_id=self.variant_id,
            config_version=self._cfgv,
            symbol=snapshot.symbol,
            strike=snapshot.strike,
            option_type=snapshot.option_type,
            signal_type=direction,
            confidence_score=round(normalized, 4),
            context={
                "rsi": _extract_indicator(snapshot.price_features, "rsi_14", "rsi"),
                "ema_trend": _ema_trend(snapshot.price_features),
                "pcr": float(snapshot.oi_features.get("pcr_oi", 0.0) or 0.0),
                "max_pain_strike": snapshot.oi_features.get("max_pain_strike"),
                "distance_to_max_pain": snapshot.distance_to_max_pain,
                "gamma_wall": snapshot.gamma_wall,
                "distance_to_gamma_wall": snapshot.distance_to_gamma_wall,
            },
            trace=trace,
            tags=tuple(sorted(tags)),
        )

    def _momentum(self, price_features: dict[str, Any], thresholds: dict[str, Any]) -> float:
        ema_fast_key = str(thresholds.get("ema_fast_key", "ema_9"))
        ema_slow_key = str(thresholds.get("ema_slow_key", "ema_21"))
        rsi_overbought = float(thresholds.get("rsi_overbought", 60.0))
        rsi_oversold = float(thresholds.get("rsi_oversold", 40.0))
        ema_fast = _extract_indicator(price_features, ema_fast_key)
        ema_slow = _extract_indicator(price_features, ema_slow_key)
        rsi = _extract_indicator(price_features, "rsi_14", "rsi")
        score = 0.0
        if ema_fast is not None and ema_slow is not None:
            score += 0.7 if ema_fast > ema_slow else -0.7 if ema_fast < ema_slow else 0.0
        if rsi is not None:
            score += 0.3 if rsi >= rsi_overbought else -0.3 if rsi <= rsi_oversold else 0.0
        return _clip(score, -1.0, 1.0)

    def _oi_signal_strength(self, oi_features: dict[str, Any]) -> float:
        mapping = {
            "LONG_BUILDUP": 0.7,
            "SHORT_COVERING": 0.5,
            "SHORT_BUILDUP": -0.7,
            "LONG_UNWINDING": -0.5,
        }
        tags = {str(x).upper() for x in oi_features.get("signals", [])}
        score = 0.0
        for tag, w in mapping.items():
            if tag in tags:
                score += w
        return _clip(score, -1.0, 1.0)

    def _gamma_alignment(
        self,
        oi_features: dict[str, Any],
        distance_to_gamma_wall: float | None,
        thresholds: dict[str, Any],
    ) -> float:
        near_points = float(thresholds.get("gamma_wall_near_points", 50.0))
        signals = {str(x).upper() for x in oi_features.get("signals", [])}
        score = 0.0
        if "GAMMA_BREAKOUT" in signals:
            score += 0.8
        if "NEGATIVE_GEX" in signals:
            score += 0.2
        if "GAMMA_WALL" in signals:
            score -= 0.3
        if distance_to_gamma_wall is not None and abs(distance_to_gamma_wall) <= near_points:
            score -= 0.2
        return _clip(score, -1.0, 1.0)

    def _mean_reversion(self, distance_to_max_pain: float | None, thresholds: dict[str, Any]) -> float:
        if distance_to_max_pain is None:
            return 0.0
        far_points = float(thresholds.get("max_pain_far_points", 120.0))
        near_points = float(thresholds.get("max_pain_near_points", 40.0))
        if distance_to_max_pain >= far_points:
            return -0.7
        if distance_to_max_pain <= -far_points:
            return 0.7
        if abs(distance_to_max_pain) <= near_points:
            return -0.1
        return 0.0

    def _pcr_bias(self, oi_features: dict[str, Any], thresholds: dict[str, Any]) -> float:
        pcr = float(oi_features.get("pcr_oi", 0.0) or 0.0)
        bull = float(thresholds.get("pcr_bullish_min", 1.1))
        bear = float(thresholds.get("pcr_bearish_max", 0.9))
        if pcr >= bull:
            return 0.4
        if pcr > 0 and pcr <= bear:
            return -0.4
        return 0.0

    def _tag_and_rules(
        self,
        snapshot: StrategySnapshot,
        direction: str,
        thresholds: dict[str, Any],
        scores: dict[str, float],
    ) -> tuple[set[str], list[str]]:
        tags: set[str] = set()
        rules: list[str] = []
        if scores["momentum"] > 0:
            rules.append("EMA_BULLISH")
        elif scores["momentum"] < 0:
            rules.append("EMA_BEARISH")
        if scores["oi"] > 0:
            rules.append("OI_BULLISH")
        elif scores["oi"] < 0:
            rules.append("OI_BEARISH")
        if scores["gamma"] > 0:
            rules.append("GAMMA_BREAKOUT")
            tags.add("GAMMA_BREAKOUT")
        if snapshot.distance_to_max_pain is not None and abs(snapshot.distance_to_max_pain) >= float(
            thresholds.get("max_pain_far_points", 120.0)
        ):
            tags.add("MEAN_REVERSION")
            rules.append("MAX_PAIN_EXTREME")
        if snapshot.distance_to_gamma_wall is not None and abs(snapshot.distance_to_gamma_wall) <= float(
            thresholds.get("gamma_wall_near_points", 50.0)
        ):
            tags.add("GAMMA_SUPPORT" if direction == "BUY" else "GAMMA_RESISTANCE")
            rules.append("GAMMA_WALL_NEAR")
        return tags, rules


class GammaBreakoutStrategy:
    name = "gamma_breakout"

    def __init__(self, variant_id: str, config_version: str, strategy_config: dict[str, Any], confidence_config: dict[str, Any]) -> None:
        self.variant_id = variant_id
        self._cfgv = config_version
        self._scfg = strategy_config
        self._ccfg = confidence_config

    def analyze(self, snapshot: StrategySnapshot) -> StrategySignal | None:
        signals = {str(x).upper() for x in snapshot.oi_features.get("signals", [])}
        if "GAMMA_BREAKOUT" not in signals:
            return None
        thresholds = dict(self._scfg.get("thresholds", {}))
        max_dist = float(thresholds.get("gamma_wall_breakout_distance", 120.0))
        if snapshot.distance_to_gamma_wall is not None and abs(snapshot.distance_to_gamma_wall) > max_dist:
            return None

        direction = "BUY" if (_ema_trend(snapshot.price_features) == "up") else "SELL"
        confidence = float(self._ccfg.get("gamma_breakout_confidence", 0.65))
        if confidence < float(self._ccfg.get("min_confidence_score", 0.55)):
            return None
        trace = {
            "inputs": {
                "ema_trend": _ema_trend(snapshot.price_features),
                "distance_to_gamma_wall": snapshot.distance_to_gamma_wall,
            },
            "rules_triggered": ["GAMMA_BREAKOUT"],
            "scores": {"gamma_score": confidence},
            "final_confidence": confidence,
        }
        return StrategySignal(
            timestamp=snapshot.timestamp,
            strategy_name=self.name,
            variant_id=self.variant_id,
            config_version=self._cfgv,
            symbol=snapshot.symbol,
            strike=snapshot.strike,
            option_type=snapshot.option_type,
            signal_type=direction,
            confidence_score=round(confidence, 4),
            context={
                "ema_trend": _ema_trend(snapshot.price_features),
                "gamma_wall": snapshot.gamma_wall,
                "distance_to_gamma_wall": snapshot.distance_to_gamma_wall,
                "max_pain_strike": snapshot.oi_features.get("max_pain_strike"),
                "distance_to_max_pain": snapshot.distance_to_max_pain,
            },
            trace=trace,
            tags=("GAMMA_BREAKOUT",),
        )


class StrategyRegistry:
    def __init__(self, config_manager: StrategyConfigManager) -> None:
        self._cfg = config_manager
        self._factories = {
            "derivatives_aware": DerivativesAwareStrategy,
            "gamma_breakout": GammaBreakoutStrategy,
        }

    def enabled_definitions(self) -> list[StrategyDefinition]:
        return [x for x in self._cfg.strategies if x.enabled and x.name in self._factories]

    def build_plugin(self, definition: StrategyDefinition, variant_id: str) -> StrategyPlugin:
        factory = self._factories[definition.name]
        variant_cfg = next((v.config for v in definition.variants if v.variant_id == variant_id), {})
        merged = _deep_merge(dict(definition.config), dict(variant_cfg))
        return factory(
            variant_id=variant_id,
            config_version=self._cfg.config_version,
            strategy_config=merged,
            confidence_config=self._cfg.confidence_config,
        )


@dataclass(frozen=True)
class _LastSignalState:
    timestamp: datetime
    price: float | None


class StrategyEngine:
    """
    Layer 5 orchestrator with:
    - config reload
    - dynamic strategy registry
    - deterministic A/B routing
    - explainable signal contract
    - dedupe + cooldown with move-based override
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = StrategyConfigManager(config or default_layer5_config())
        self._registry = StrategyRegistry(self._cfg_mgr)
        self._plugins: dict[tuple[str, str], StrategyPlugin] = {}
        self._price_frames: dict[tuple[str, datetime], list[dict[str, Any]]] = {}
        self._oi_frames: dict[tuple[str, datetime], dict[str, Any]] = {}
        self._last_signal_state: dict[tuple[str, str, str, float, str, str], _LastSignalState] = {}
        self._seen_interval_keys: set[tuple[str, str, datetime, str, float, str, str]] = set()

    @property
    def config_version(self) -> str:
        return self._cfg_mgr.config_version

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)
        self._registry = StrategyRegistry(self._cfg_mgr)
        self._plugins.clear()

    def process_market_event(self, event: dict[str, Any]) -> list[StrategySignal]:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip()
        if not index:
            return []

        if stream in {"feature", "market_feature"}:
            if payload.get("resolution") != "1m":
                return []
            bucket = _bucket_1m(payload.get("timestamp", event.get("collected_at")))
            payload["index"] = index
            self._price_frames.setdefault((index, bucket), []).append(payload)
            return self._evaluate_bucket(index, bucket)

        if stream in {"oi_feature", "market_oi_feature"}:
            bucket = _bucket_1m(payload.get("timestamp", event.get("collected_at")))
            payload["index"] = index
            self._oi_frames[(index, bucket)] = payload
            return self._evaluate_bucket(index, bucket)
        return []

    def _evaluate_bucket(self, index: str, bucket: datetime) -> list[StrategySignal]:
        prices = self._price_frames.get((index, bucket), [])
        oi = self._oi_frames.get((index, bucket))
        if not prices or oi is None:
            return []

        emitted: list[StrategySignal] = []
        for price in prices:
            snapshot = self._build_snapshot(bucket, price, oi)
            for definition in self._registry.enabled_definitions():
                variant_id = self._route_variant(definition, snapshot)
                plugin_key = (definition.name, variant_id)
                plugin = self._plugins.get(plugin_key)
                if plugin is None:
                    plugin = self._registry.build_plugin(definition, variant_id)
                    self._plugins[plugin_key] = plugin
                signal = plugin.analyze(snapshot)
                if signal is None:
                    continue
                if not self._should_emit(signal, snapshot):
                    continue
                emitted.append(signal)
        return emitted

    def _build_snapshot(self, bucket: datetime, price: dict[str, Any], oi: dict[str, Any]) -> StrategySnapshot:
        symbol = str(price.get("symbol", ""))
        strike = float(price.get("strike", _extract_strike(symbol) or 0.0))
        option_type = str(price.get("option_type", _extract_option_type(symbol) or "")).upper()
        oi_enriched = dict(oi)

        max_pain = oi_enriched.get("max_pain_strike")
        if max_pain is None:
            profile = oi_enriched.get("oi_profile") or oi_enriched.get("contracts") or []
            if isinstance(profile, list):
                max_pain = compute_max_pain_efficient(profile)
                oi_enriched["max_pain_strike"] = max_pain

        gamma_wall = _extract_gamma_wall(oi_enriched)
        if gamma_wall is not None:
            oi_enriched["gamma_wall"] = gamma_wall
        dist_max_pain = (strike - float(max_pain)) if (max_pain is not None and strike > 0) else None
        dist_gamma_wall = (strike - float(gamma_wall)) if (gamma_wall is not None and strike > 0) else None

        return StrategySnapshot(
            timestamp=bucket,
            index=str(price.get("index", oi.get("index", ""))),
            symbol=symbol,
            strike=strike,
            option_type=option_type,
            price_features=price,
            oi_features=oi_enriched,
            distance_to_max_pain=dist_max_pain,
            gamma_wall=gamma_wall,
            distance_to_gamma_wall=dist_gamma_wall,
            missing_flags=MissingDataFlags(price_features_missing=False, oi_features_missing=False),
        )

    def _route_variant(self, definition: StrategyDefinition, snapshot: StrategySnapshot) -> str:
        variants = definition.variants
        if len(variants) == 1:
            return variants[0].variant_id
        key = f"{definition.name}|{snapshot.symbol}|{snapshot.strike}|{snapshot.timestamp.isoformat()}"
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        bucket = int(digest[:8], 16) % 100
        cursor = 0
        for variant in variants:
            cursor += variant.traffic_pct
            if bucket < cursor:
                return variant.variant_id
        return variants[-1].variant_id

    def _should_emit(self, signal: StrategySignal, snapshot: StrategySnapshot) -> bool:
        interval_key = (
            signal.strategy_name,
            signal.variant_id,
            _bucket_1m(signal.timestamp),
            signal.symbol,
            signal.strike,
            signal.option_type,
            signal.signal_type,
        )
        if interval_key in self._seen_interval_keys:
            return False

        dedupe = self._cfg_mgr.dedupe_config
        cooldown_key = (
            signal.strategy_name,
            signal.variant_id,
            signal.symbol,
            signal.strike,
            signal.option_type,
            signal.signal_type,
        )
        last = self._last_signal_state.get(cooldown_key)
        now_price = _extract_price(snapshot.price_features)
        if last is not None:
            blocked_until = last.timestamp + timedelta(minutes=dedupe.cooldown_minutes)
            if signal.timestamp < blocked_until:
                if now_price is None or last.price is None:
                    return False
                if abs(now_price - last.price) < dedupe.min_price_move_for_repeat_signal:
                    return False

        self._seen_interval_keys.add(interval_key)
        self._last_signal_state[cooldown_key] = _LastSignalState(timestamp=signal.timestamp, price=now_price)
        return True


def _extract_indicator(payload: dict[str, Any], *keys: str) -> float | None:
    indicators = payload.get("indicators")
    if not isinstance(indicators, dict):
        return None
    for key in keys:
        val = indicators.get(key)
        if val is not None:
            return float(val)
    return None


def _ema_trend(payload: dict[str, Any]) -> str:
    fast = _extract_indicator(payload, "ema_9", "ema_8")
    slow = _extract_indicator(payload, "ema_21", "ema_20")
    if fast is None or slow is None:
        return "unknown"
    if fast > slow:
        return "up"
    if fast < slow:
        return "down"
    return "flat"


def _extract_strike(symbol: str) -> float | None:
    digits = "".join(ch for ch in symbol if ch.isdigit())
    if not digits:
        return None
    token = digits[-5:]
    try:
        return float(token)
    except Exception:
        return None


def _extract_option_type(symbol: str) -> str | None:
    up = symbol.upper()
    if "CE" in up:
        return "CE"
    if "PE" in up:
        return "PE"
    return None


def _extract_gamma_wall(oi_features: dict[str, Any]) -> float | None:
    if oi_features.get("nearest_gamma_wall") is not None:
        return float(oi_features["nearest_gamma_wall"])
    if oi_features.get("gamma_wall") is not None:
        return float(oi_features["gamma_wall"])
    gamma_by_strike = oi_features.get("gamma_by_strike")
    if isinstance(gamma_by_strike, dict) and gamma_by_strike:
        best_strike = max(gamma_by_strike.keys(), key=lambda k: abs(float(gamma_by_strike[k])))
        try:
            return float(best_strike)
        except Exception:
            return None
    return None


def _weighted_scores(components: dict[str, float], weights: dict[str, float]) -> tuple[float, float]:
    raw_total = 0.0
    normalized_total = 0.0
    weight_total = 0.0
    for key, score in components.items():
        w = float(weights.get(key, 0.0))
        if w <= 0:
            continue
        s = _clip(score, -1.0, 1.0)
        raw_total += w * s
        normalized_total += w * _normalize_signed(s)
        weight_total += w
    if weight_total <= 0:
        return 0.0, 0.0
    return raw_total / weight_total, normalized_total / weight_total


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def _extract_price(price_features: dict[str, Any]) -> float | None:
    value = price_features.get("close", price_features.get("ltp"))
    if value is None:
        return None
    try:
        return float(value)
    except Exception:
        return None
