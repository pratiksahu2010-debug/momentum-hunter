"""
engines_a2.py — A2: Volume Expansion + Price Impulse engine.

Detects price displacement accompanied by relative-volume expansion.
Validates completed candles and rejects malformed or illiquid prints.

From Bot A doc:
"A2 — Volume Expansion + Price Impulse: Detect price displacement accompanied
by relative-volume expansion. Validate completed candles and reject malformed
or illiquid prints."
"""

import logging
import numpy as np
import os
from typing import Optional, Dict, Any

from indicators import IndicatorResult
from data_feed import Candle
from engines import EngineResult

logger = logging.getLogger("bot_a.engine.A2")


class EngineA2:
    """A2 — Volume Expansion + Price Impulse engine."""

    def __init__(self, config: Any):
        self.config = config
        self.rel_vol = float(config.A2_REL_VOL)  # e.g., 1.8x average volume
        self.min_body_pct = float(config.A2_MIN_BODY_PCT)  # e.g., 0.5% minimum body

    def evaluate(self, candle: Candle, indicators: IndicatorResult) -> Optional[EngineResult]:
        """Evaluate A2 Volume Expansion + Price Impulse.

        Returns EngineResult if conditions met, None otherwise.
        """
        try:
            # Basic candle validity
            if candle.range <= 0:
                return None

            rel_volume = indicators.rel_volume
            candle_body = indicators.candle_body
            candle_range = indicators.candle_range
            close_location = indicators.close_location
            atr = indicators.atr

            # Condition 1: Relative volume expansion
            vol_expansion = rel_volume > self.rel_vol

            # min_body_pct is a percentage of traded price (not a percentage
            # of the candle's own range). Also require a decisive candle body.
            body_pct = (abs(candle_body) / candle.close) * 100.0 if candle.close > 0 else 0.0
            body_fraction = abs(candle_body) / candle_range if candle_range > 0 else 0.0
            strong_displacement = (
                body_pct >= self.min_body_pct
                and body_fraction >= 0.50
                and np.isfinite(body_pct)
                and np.isfinite(body_fraction)
            )

            # Condition 3: Validate completed candle (no malformed/illiquid prints)
            if candle_range > 0 and abs(candle_body) / candle_range < 0.1:
                logger.debug("A2: Rejecting — tiny body (%s) relative to range, possible illiquid print",
                             abs(candle_body) / candle_range)
                return None

            # Condition 4: Price must have meaningful displacement from prior level
            if not strong_displacement:
                logger.debug("A2: Rejecting — insufficient displacement (body %s%%, min %s%%)",
                             body_pct * 100, self.min_body_pct)
                return None

            # Condition 5: Reject malformed OHLCV
            if (
                not all(np.isfinite(float(v)) for v in (candle.open, candle.high, candle.low, candle.close, candle.volume))
                or candle.open > candle.high or candle.open < candle.low
                or candle.close > candle.high or candle.close < candle.low
                or candle.volume < 0 or candle.close <= 0
            ):
                return None

            # Determine direction based on body sign
            direction = "LONG" if candle_body > 0 else "SHORT"

            # Compute score (1-10 scale)
            score_components = []
            if vol_expansion:
                score_components.append("vol expansion")
            if strong_displacement:
                score_components.append("price displacement")

            base_score = 5.0
            component_bonus = len(score_components) * 1.0
            raw_score = base_score + component_bonus
            score = min(raw_score, 10.0)

            details = (
                f"A2 Volume Expansion: vol_exp={vol_expansion}, body_pct={body_pct:.2f}, "
                f"dir={direction}, rel_vol={rel_volume:.2f}, body_price_pct={body_pct:.3f}, body_range_pct={body_fraction:.2f}"
            )

            timestamp = int(candle.timestamp)
            threshold = self._get_threshold(direction)

            return EngineResult(
                engine_name="A2",
                symbol=candle.symbol,
                direction=direction,
                candle_time=timestamp,
                threshold=threshold,
                score=score,
                conditions_met=(vol_expansion and strong_displacement),
                details=details,
                timestamp=timestamp,
            )

        except Exception as e:
            logger.error("A2 evaluation error: %s", e, exc_info=True)
            return None

    def _get_threshold(self, direction: str) -> float:
        """Get threshold for the given direction."""
        base = float(os.environ.get("DEFAULT_ALERT_THRESHOLD", "7"))
        return base
