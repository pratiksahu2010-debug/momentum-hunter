"""
engines_a1.py — A1: Momentum Explosion engine.

Detects sharp ATR-normalized acceleration with strong candle body/close location,
rising short-term ROC and meaningful volume expansion. Avoid triggering on one
isolated abnormal candle.

From Bot A doc:
"A1 — Momentum Explosion: Detect sharp ATR-normalized acceleration with strong
candle body/close location, rising short-term ROC and meaningful volume expansion.
Avoid triggering on one isolated abnormal candle."
"""

import logging
import numpy as np
from typing import Optional, Dict, Any
import os

from indicators import IndicatorResult
from data_feed import Candle
from engines import EngineResult

logger = logging.getLogger("bot_a.engine.A1")


class EngineA1:
    """A1 — Momentum Explosion engine."""

    def __init__(self, config: Any):
        self.config = config
        self.atr_multiplier = float(
            config.A1_ATR_MULTIPLIER
        )  # e.g., 2.0: acceleration must be 2x ATR
        configured_window = int(config.A1_ROC_WINDOW)
        # IndicatorSuite exposes deterministic 5- and 10-bar ROC series.
        self.roc_window = 10 if configured_window >= 10 else 5
        self.vol_expansion = float(config.A1_VOL_EXPANSION)  # e.g., 1.5x avg volume

    def evaluate(self, candle: Candle, indicators: IndicatorResult) -> Optional[EngineResult]:
        """Evaluate A1 Momentum Explosion.

        Returns EngineResult if conditions met, None otherwise.
        """
        try:
            # Extract indicator values
            atr = indicators.atr
            roc_5 = indicators.roc_5
            roc_10 = indicators.roc_10
            roc_signal = roc_10 if self.roc_window == 10 else roc_5
            rel_volume = indicators.rel_volume
            candle_body = indicators.candle_body
            candle_range = indicators.candle_range
            close_location = indicators.close_location

            # Basic validity checks
            if np.isnan(atr) or atr <= 0:
                logger.debug("A1: Invalid ATR (%s)", atr)
                return None
            if not np.isfinite(roc_signal):
                logger.debug("A1: Invalid ROC_%s (%s)", self.roc_window, roc_signal)
                return None

            # ROC is a percentage while ATR is an absolute price distance.
            # Convert ROC back into price displacement before ATR normalization.
            prior_close = candle.close / (1.0 + roc_signal / 100.0) if (1.0 + roc_signal / 100.0) > 0 else np.nan
            if not np.isfinite(prior_close) or prior_close <= 0:
                logger.debug("A1: Invalid implied prior close from ROC (%s)", roc_5)
                return None
            displacement = abs(float(candle.close) - prior_close)
            atr_normalized_roc = displacement / atr
            acceleration_condition = atr_normalized_roc > self.atr_multiplier

            # Condition 2: Strong candle body/close location
            body_strength = abs(candle_body) / candle_range if candle_range > 0 else 0
            strong_body = body_strength > 0.5

            # Close location: close should be toward the upper end of the range (for LONG)
            strong_close_loc = abs(close_location) > 0.6

            # Condition 3: Meaningful volume expansion
            vol_expansion = rel_volume > self.vol_expansion

            # Directional ROC confirmation is symmetric for LONG and SHORT.
            roc_directional = (
                (roc_signal > 0 and close_location > 0)
                or (roc_signal < 0 and close_location < 0)
            )

            # Keep the 5- and 10-bar trend directions aligned even when the
            # selected acceleration window is 10 bars.
            roc_aligned = True
            if np.isfinite(roc_5) and np.isfinite(roc_10):
                roc_aligned = (roc_5 > 0 and roc_10 > 0) or (roc_5 < 0 and roc_10 < 0)
                if not roc_aligned:
                    logger.debug(
                        "A1: Suppressed — ROC5 (%s) and ROC10 (%s) disagree", roc_5, roc_10
                    )

            conditions_met = (
                acceleration_condition
                and strong_body
                and strong_close_loc
                and vol_expansion
                and roc_directional
                and roc_aligned
            )

            if not conditions_met:
                return None

            # Direction follows both the ROC sign and candle close location.
            direction = "LONG" if roc_signal > 0 and close_location > 0 else "SHORT"

            # Compute score (1-10 scale, normalized to 10)
            score_components = []
            if acceleration_condition:
                score_components.append("ATR-norm accel")
            if strong_body:
                score_components.append("strong body")
            if strong_close_loc:
                score_components.append("strong close loc")
            if vol_expansion:
                score_components.append("vol expansion")
            if roc_directional and roc_aligned:
                score_components.append("ROC direction confirmed")

            base_score = 5.0
            component_bonus = len(score_components) * 1.0
            raw_score = base_score + component_bonus
            score = min(raw_score, 10.0)

            details = (
                f"A1 Momentum Explosion: accel={acceleration_condition}, "
                f"body_strength={body_strength:.2f}, close_loc={close_location:.2f}, "
                f"rel_vol={rel_volume:.2f}, roc{self.roc_window}={roc_signal:.2f}%, displacement_atr={atr_normalized_roc:.2f}, dir={direction}"
            )

            timestamp = int(candle.timestamp)
            threshold = self._get_threshold(direction)

            return EngineResult(
                engine_name="A1",
                symbol=candle.symbol,
                direction=direction,
                candle_time=timestamp,
                threshold=threshold,
                score=score,
                conditions_met=conditions_met,
                details=details,
                timestamp=timestamp,
            )

        except Exception as e:
            logger.error("A1 evaluation error: %s", e, exc_info=True)
            return None

    def _get_threshold(self, direction: str) -> float:
        """Get threshold for the given direction."""
        base = float(os.environ.get("DEFAULT_ALERT_THRESHOLD", "7"))
        return base
