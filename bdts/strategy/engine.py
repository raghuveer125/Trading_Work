"""
Canonical Layer 5: derivatives-aware strategy engine.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import math
from typing import Any, Protocol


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
    symbol: str
    strike: float
    option_type: str
    signal_type: str
    confidence_score: float
    context: dict[str, Any]
    tags: tuple[str, ...]


class StrategyPlugin(Protocol):
    name: str

    def analyze(self, snapshot: StrategySnapshot) -> StrategySignal | None: ...


@dataclass
class DerivativesStrategyConfig:
    min_confidence_score: float = 55.0
    cooldown_minutes: int = 10
    max_pain_far_points: float = 120.0
    max_pain_near_points: float = 40.0
    gamma_wall_near_points: float = 50.0
    # Must be config-driven, not hardcoded in logic.
    weights: dict[str, float] = field(
        default_factory=lambda: {
            "momentum_score": 0.30,
            "oi_signal_strength": 0.25,
            "gamma_alignment": 0.20,
            "mean_reversion_bias": 0.15,
            "pcr_bias": 0.10,
        }
    )


def compute_max_pain_efficient(contracts: list[dict[str, Any]]) -> float | None:
    """
    O(n log n) max-pain by strike using prefix/suffix cumulative sums.

    Input rows can be either:
    - {"strike": ..., "option_type"/"side": "CE|PE", "oi": ...}
    - {"strike": ..., "ce_oi": ..., "pe_oi": ...}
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
    name = "derivatives_aware_v1"

    def __init__(self, config: DerivativesStrategyConfig | None = None) -> None:
        self._cfg = config or DerivativesStrategyConfig()

    def analyze(self, snapshot: StrategySnapshot) -> StrategySignal | None:
        if snapshot.missing_flags.price_features_missing or snapshot.missing_flags.oi_features_missing:
            return None

        momentum_score = self._momentum(snapshot.price_features)
        oi_signal_strength = self._oi_signal_strength(snapshot.oi_features)
        gamma_alignment = self._gamma_alignment(snapshot.oi_features, snapshot.distance_to_gamma_wall)
        mean_reversion_bias = self._mean_reversion(snapshot.distance_to_max_pain)
        pcr_bias = self._pcr_bias(snapshot.oi_features)

        components = {
            "momentum_score": momentum_score,
            "oi_signal_strength": oi_signal_strength,
            "gamma_alignment": gamma_alignment,
            "mean_reversion_bias": mean_reversion_bias,
            "pcr_bias": pcr_bias,
        }
        # Avoid single-feature decisions.
        participating = sum(1 for v in components.values() if abs(v) >= 0.2)
        if participating < 2:
            return None

        raw = 0.0
        for key, value in components.items():
            raw += self._cfg.weights.get(key, 0.0) * value
        raw = _clip(raw, -1.0, 1.0)
        confidence = round(abs(raw) * 100.0, 2)
        if confidence < self._cfg.min_confidence_score:
            return None

        signal_type = "BUY" if raw > 0 else "SELL"
        tags = self._tags(snapshot, signal_type)
        return StrategySignal(
            timestamp=snapshot.timestamp,
            strategy_name=self.name,
            symbol=snapshot.symbol,
            strike=snapshot.strike,
            option_type=snapshot.option_type,
            signal_type=signal_type,
            confidence_score=confidence,
            context={
                "rsi": _extract_indicator(snapshot.price_features, "rsi_14", "rsi"),
                "ema_trend": _ema_trend(snapshot.price_features),
                "pcr": float(snapshot.oi_features.get("pcr_oi", 0.0) or 0.0),
                "max_pain_strike": snapshot.oi_features.get("max_pain_strike"),
                "distance_to_max_pain": snapshot.distance_to_max_pain,
                "gamma_wall": snapshot.gamma_wall,
                "distance_to_gamma_wall": snapshot.distance_to_gamma_wall,
            },
            tags=tuple(sorted(tags)),
        )

    def _momentum(self, price_features: dict[str, Any]) -> float:
        ema_fast = _extract_indicator(price_features, "ema_9", "ema_8")
        ema_slow = _extract_indicator(price_features, "ema_21", "ema_20")
        rsi = _extract_indicator(price_features, "rsi_14", "rsi")
        score = 0.0
        if ema_fast is not None and ema_slow is not None:
            if ema_fast > ema_slow:
                score += 0.75
            elif ema_fast < ema_slow:
                score -= 0.75
        if rsi is not None:
            if rsi >= 60:
                score += 0.25
            elif rsi <= 40:
                score -= 0.25
        return _clip(score, -1.0, 1.0)

    def _oi_signal_strength(self, oi_features: dict[str, Any]) -> float:
        tags = {str(x).upper() for x in oi_features.get("signals", [])}
        score = 0.0
        if "LONG_BUILDUP" in tags:
            score += 0.7
        if "SHORT_COVERING" in tags:
            score += 0.5
        if "SHORT_BUILDUP" in tags:
            score -= 0.7
        if "LONG_UNWINDING" in tags:
            score -= 0.5
        return _clip(score, -1.0, 1.0)

    def _gamma_alignment(self, oi_features: dict[str, Any], distance_to_gamma_wall: float | None) -> float:
        signals = {str(x).upper() for x in oi_features.get("signals", [])}
        score = 0.0
        if "GAMMA_BREAKOUT" in signals:
            score += 0.8
        if "NEGATIVE_GEX" in signals:
            score += 0.25
        if "GAMMA_WALL" in signals:
            score -= 0.35
        if distance_to_gamma_wall is not None and abs(distance_to_gamma_wall) <= self._cfg.gamma_wall_near_points:
            score -= 0.25
        return _clip(score, -1.0, 1.0)

    def _mean_reversion(self, distance_to_max_pain: float | None) -> float:
        if distance_to_max_pain is None:
            return 0.0
        if distance_to_max_pain >= self._cfg.max_pain_far_points:
            return -0.7
        if distance_to_max_pain <= -self._cfg.max_pain_far_points:
            return 0.7
        if abs(distance_to_max_pain) <= self._cfg.max_pain_near_points:
            return -0.1
        return 0.0

    def _pcr_bias(self, oi_features: dict[str, Any]) -> float:
        pcr = float(oi_features.get("pcr_oi", 0.0) or 0.0)
        if pcr >= 1.1:
            return 0.4
        if pcr <= 0.9 and pcr > 0:
            return -0.4
        return 0.0

    def _tags(self, snapshot: StrategySnapshot, signal_type: str) -> set[str]:
        tags: set[str] = set()
        if snapshot.distance_to_max_pain is not None and abs(snapshot.distance_to_max_pain) >= self._cfg.max_pain_far_points:
            tags.add("MEAN_REVERSION")
        if snapshot.distance_to_gamma_wall is not None:
            if abs(snapshot.distance_to_gamma_wall) <= self._cfg.gamma_wall_near_points:
                tags.add("GAMMA_SUPPORT" if signal_type == "BUY" else "GAMMA_RESISTANCE")
        oi_tags = {str(x).upper() for x in snapshot.oi_features.get("signals", [])}
        if "GAMMA_BREAKOUT" in oi_tags:
            tags.add("GAMMA_BREAKOUT")
        return tags


class StrategyEngine:
    """
    Layer 5 orchestrator:
    - time-aligned merge of Layer 4a + 4b features
    - derived max-pain/gamma fields
    - plugin analyze(snapshot) dispatch
    - per-interval dedupe + cooldown
    """

    def __init__(
        self,
        strategies: list[StrategyPlugin] | None = None,
        config: DerivativesStrategyConfig | None = None,
    ) -> None:
        self._config = config or DerivativesStrategyConfig()
        self._strategies: list[StrategyPlugin] = strategies or [DerivativesAwareStrategy(self._config)]
        self._price_frames: dict[tuple[str, datetime], list[dict[str, Any]]] = {}
        self._oi_frames: dict[tuple[str, datetime], dict[str, Any]] = {}
        self._last_signal_at: dict[tuple[str, str, str, float, str, str], datetime] = {}
        self._seen_interval_keys: set[tuple[str, datetime, str, float, str, str, str]] = set()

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

        signals: list[StrategySignal] = []
        for price in prices:
            snapshot = self._build_snapshot(bucket=bucket, price=price, oi=oi)
            for strategy in self._strategies:
                signal = strategy.analyze(snapshot)
                if signal is None:
                    continue
                if not self._should_emit(signal):
                    continue
                signals.append(signal)
        return signals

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
            missing_flags=MissingDataFlags(
                price_features_missing=False,
                oi_features_missing=False,
            ),
        )

    def _should_emit(self, signal: StrategySignal) -> bool:
        interval_key = (
            signal.strategy_name,
            _bucket_1m(signal.timestamp),
            signal.symbol,
            signal.strike,
            signal.option_type,
            signal.signal_type,
            str(signal.context.get("max_pain_strike")),
        )
        if interval_key in self._seen_interval_keys:
            return False

        cooldown_key = (
            signal.strategy_name,
            signal.symbol,
            signal.option_type,
            signal.strike,
            signal.signal_type,
            str(signal.context.get("max_pain_strike")),
        )
        last = self._last_signal_at.get(cooldown_key)
        if last is not None and signal.timestamp < (last + timedelta(minutes=self._config.cooldown_minutes)):
            return False

        self._seen_interval_keys.add(interval_key)
        self._last_signal_at[cooldown_key] = signal.timestamp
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
    # Take last 5 digits for common Indian option symbols.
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
