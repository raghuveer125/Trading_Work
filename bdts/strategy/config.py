"""
Layer 5 config models and runtime reload validation.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from bdts.core.config_service import ConfigService


@dataclass(frozen=True)
class StrategyVariant:
    variant_id: str
    traffic_pct: int
    config: dict[str, Any]


@dataclass(frozen=True)
class StrategyDefinition:
    name: str
    enabled: bool
    config: dict[str, Any]
    variants: tuple[StrategyVariant, ...]


@dataclass(frozen=True)
class EngineDedupeConfig:
    cooldown_minutes: int
    min_price_move_for_repeat_signal: float


def default_layer5_config() -> dict[str, Any]:
    return {
        "config_version": "layer5.v2",
        "confidence": {
            "min_confidence_score": 0.55,
            "gamma_breakout_confidence": 0.65,
            "weights": {
                "momentum": 0.30,
                "oi": 0.25,
                "gamma": 0.25,
                "mean_reversion": 0.10,
                "pcr": 0.10,
            },
        },
        "dedupe": {
            "cooldown_minutes": 10,
            "min_price_move_for_repeat_signal": 5.0,
        },
        "strategies": [
            {
                "name": "derivatives_aware",
                "enabled": True,
                "config": {
                    "min_active_features": 2,
                    "thresholds": {
                        "ema_fast_key": "ema_9",
                        "ema_slow_key": "ema_21",
                        "rsi_overbought": 60.0,
                        "rsi_oversold": 40.0,
                        "pcr_bullish_min": 1.1,
                        "pcr_bearish_max": 0.9,
                        "max_pain_far_points": 120.0,
                        "max_pain_near_points": 40.0,
                        "gamma_wall_near_points": 50.0,
                    },
                },
                "variants": ["v1"],
                "traffic_split": [100],
            }
        ],
    }


class StrategyConfigManager:
    def __init__(self, config: dict[str, Any]) -> None:
        self._raw: dict[str, Any] = {}
        self._strategies: tuple[StrategyDefinition, ...] = ()
        self.reload(config)

    @classmethod
    def from_config_service(cls, config_service: ConfigService) -> "StrategyConfigManager":
        layer5_cfg = config_service.get("strategy_engine.layer5", None)
        if isinstance(layer5_cfg, dict) and layer5_cfg:
            return cls(layer5_cfg)
        return cls(default_layer5_config())

    def reload(self, config: dict[str, Any]) -> None:
        validated = self._validate(config)
        self._raw = validated
        self._strategies = self._parse_strategies(validated)

    @property
    def config_version(self) -> str:
        return str(self._raw.get("config_version", "layer5.unknown"))

    @property
    def confidence_config(self) -> dict[str, Any]:
        return dict(self._raw.get("confidence", {}))

    @property
    def dedupe_config(self):
        dedupe = self._raw.get("dedupe", {})
        return EngineDedupeConfig(
            cooldown_minutes=int(dedupe.get("cooldown_minutes", 10)),
            min_price_move_for_repeat_signal=float(dedupe.get("min_price_move_for_repeat_signal", 5.0)),
        )

    @property
    def strategies(self) -> tuple[StrategyDefinition, ...]:
        return self._strategies

    def _validate(self, config: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(config, dict):
            raise ValueError("layer5 config must be object")
        if "strategies" not in config or not isinstance(config["strategies"], list):
            raise ValueError("layer5 config requires strategies[]")
        confidence = config.get("confidence", {})
        if not isinstance(confidence, dict):
            raise ValueError("confidence must be object")
        min_conf = float(confidence.get("min_confidence_score", 0.55))
        if min_conf < 0.0 or min_conf > 1.0:
            raise ValueError("confidence.min_confidence_score must be 0..1")
        weights = confidence.get("weights", {})
        if not isinstance(weights, dict) or not weights:
            raise ValueError("confidence.weights must be non-empty object")
        if sum(max(float(v), 0.0) for v in weights.values()) <= 0:
            raise ValueError("confidence.weights must have positive total")

        dedupe = config.get("dedupe", {})
        if not isinstance(dedupe, dict):
            raise ValueError("dedupe must be object")
        if int(dedupe.get("cooldown_minutes", 1)) < 0:
            raise ValueError("dedupe.cooldown_minutes must be >= 0")
        if float(dedupe.get("min_price_move_for_repeat_signal", 0.0)) < 0:
            raise ValueError("dedupe.min_price_move_for_repeat_signal must be >= 0")

        for strategy in config["strategies"]:
            if not isinstance(strategy, dict):
                raise ValueError("strategy entry must be object")
            name = str(strategy.get("name", "")).strip()
            if not name:
                raise ValueError("strategy.name is required")
            variants = strategy.get("variants", ["v1"])
            split = strategy.get("traffic_split", [100])
            if not isinstance(variants, list) or not variants:
                raise ValueError(f"strategy {name}: variants must be non-empty list")
            if not isinstance(split, list) or len(split) != len(variants):
                raise ValueError(f"strategy {name}: traffic_split must match variants")
            int_split = [int(x) for x in split]
            if sum(int_split) != 100:
                raise ValueError(f"strategy {name}: traffic_split must sum to 100")
            if any(x <= 0 for x in int_split):
                raise ValueError(f"strategy {name}: traffic_split values must be > 0")
        return dict(config)

    def _parse_strategies(self, config: dict[str, Any]) -> tuple[StrategyDefinition, ...]:
        defs: list[StrategyDefinition] = []
        for row in config.get("strategies", []):
            name = str(row.get("name"))
            enabled = bool(row.get("enabled", False))
            base_cfg = dict(row.get("config", {}))
            variants = [str(v) for v in row.get("variants", ["v1"])]
            split = [int(x) for x in row.get("traffic_split", [100])]
            variant_cfgs = dict(row.get("variant_configs", {}))

            parsed_variants: list[StrategyVariant] = []
            for variant_id, pct in zip(variants, split):
                parsed_variants.append(
                    StrategyVariant(
                        variant_id=variant_id,
                        traffic_pct=pct,
                        config=dict(variant_cfgs.get(variant_id, {})),
                    )
                )
            defs.append(
                StrategyDefinition(
                    name=name,
                    enabled=enabled,
                    config=base_cfg,
                    variants=tuple(parsed_variants),
                )
            )
        return tuple(defs)
