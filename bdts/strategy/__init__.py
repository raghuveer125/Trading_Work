"""
Canonical Layer 5 strategy engine exports.
"""

from bdts.strategy.engine import (
    DerivativesAwareStrategy,
    MissingDataFlags,
    GammaBreakoutStrategy,
    StrategyRegistry,
    StrategyEngine,
    StrategyPlugin,
    StrategySignal,
    StrategySnapshot,
    compute_max_pain_efficient,
)
from bdts.strategy.config import (
    EngineDedupeConfig,
    StrategyConfigManager,
    StrategyDefinition,
    StrategyVariant,
    default_layer5_config,
)
from bdts.strategy.publisher import StrategySignalPublisher

__all__ = [
    "MissingDataFlags",
    "StrategySnapshot",
    "StrategySignal",
    "StrategyPlugin",
    "DerivativesAwareStrategy",
    "GammaBreakoutStrategy",
    "StrategyRegistry",
    "StrategyEngine",
    "StrategySignalPublisher",
    "EngineDedupeConfig",
    "StrategyConfigManager",
    "StrategyDefinition",
    "StrategyVariant",
    "default_layer5_config",
    "compute_max_pain_efficient",
]
