"""
engines.py — 8 signal engines (A1–A8), adapted from Bot A for Delta Exchange India.

Each engine is independent and exposes evaluate(ctx) -> EngineResult.
A central orchestrator aggregates results.
Engine-specific thresholds are configurable starting defaults (per config.py).
"""

import logging
import math
from typing import Dict, Any, List, Optional, Tuple
import numpy as np

from indicators import IndicatorResult
from data_feed import Candle

logger = logging.getLogger("momentum.engines")


# --- Engine result model ---

class EngineResult:
    """Result from a single engine evaluation."""

    __slots__ = (
        "engine_name", "symbol", "direction", "candle_time",
        "threshold", "score", "conditions_met", "details",
        "timestamp", "should_send", "dedup_key", "indicators_ctx",
    )

    def __init__(
        self,
        engine_name: str,
        symbol: str,
        direction: str,  # "LONG" or "SHORT"
        candle_time: int,
        threshold: float,
        score: float,
        conditions_met: bool,
        details: str,
        timestamp: int,
        indicators_ctx: Optional[Dict[str, Any]] = None,
    ):
        self.engine_name = engine_name
        self.symbol = symbol
        self.direction = direction
        self.candle_time = candle_time
        self.threshold = threshold
        self.score = score
        self.conditions_met = bool(conditions_met)
        self.details = details
        self.timestamp = timestamp
        self.indicators_ctx = dict(indicators_ctx or {})
        # Dedup key: same symbol + engine + direction + candle time
        self.dedup_key = (symbol, engine_name, direction, candle_time)

        # A high score alone is insufficient: the engine must satisfy its own
        # conditions as well as the configured score threshold.
        self.should_send = bool(conditions_met) and float(score) >= float(threshold)


class EngineSuite:
    """Manage only A1, A2, A5, A8 engines, each independent."""

    def __init__(self, config: Any):
        self.config = config
        self.engines: List[Any] = []
        self._init_engines()

    def _init_engines(self):
        """Initialize only this bot's isolated strategy engines."""
        from engines_a1 import EngineA1
        from engines_a2 import EngineA2
        from engines_a5 import EngineA5
        from engines_a8 import EngineA8

        self.engines = [
            EngineA1(self.config),
            EngineA2(self.config),
            EngineA5(self.config),
            EngineA8(self.config),
        ]
        logger.info("Initialized 4 momentum engines: %s",
                    [type(engine).__name__.replace("Engine", "") for engine in self.engines])

    def evaluate_all(
        self, symbol: str, ctx: Dict[str, Any]
    ) -> List[EngineResult]:
        """Evaluate all engines for a symbol given context.

        Each engine runs independently. One error does not stop others.
        Returns list of EngineResult, one per engine that produced output.
        """
        results = []
        candle = ctx.get("candle")
        indicators_result = ctx.get("indicators")

        if candle is None or indicators_result is None:
            logger.warning("Missing candle or indicators in engine evaluation ctx")
            return results

        for engine in self.engines:
            try:
                history = ctx.get("history") or [candle]
                previous = ctx.get("previous_indicators")
                name = engine.__class__.__name__
                if name in ("EngineA3", "EngineA8"):
                    result = engine.evaluate(candle, history, ctx.get("daily_history"))
                elif name in ("EngineA4", "EngineA6"):
                    result = engine.evaluate(candle, history)
                elif name == "EngineA7":
                    result = engine.evaluate(
                        candle, history, indicators_result, ctx.get("daily_history")
                    )
                elif name == "EngineA5":
                    result = engine.evaluate(candle, indicators_result, previous, history)
                else:
                    result = engine.evaluate(candle, indicators_result)
                if result is not None:
                    results.append(result)
            except Exception as e:
                logger.error(
                    "Engine %s evaluation error for %s: %s",
                    type(engine).__name__, symbol, e,
                    exc_info=True,
                )
                # Per main requirements: "One error must not stop the others"
                # Continue to next engine

        return results

    def get_engine(self, name: str) -> Optional[Any]:
        """Get engine by name."""
        for engine in self.engines:
            if type(engine).__name__.replace("Engine", "") == name:
                return engine
        return None
