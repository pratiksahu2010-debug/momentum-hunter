"""
engines_a5.py — A5: Bollinger/Keltner Squeeze Release engine.

Detects volatility compression and triggers on the first valid release in either
direction. Uses a state transition to prevent repeated alerts.

From Bot A doc:
"A5 — Bollinger/Keltner Squeeze Release: Detect volatility compression and
trigger on the first valid release in either direction. Use a state transition
to prevent repeated alerts."
"""

import logging
import numpy as np
import os
from typing import Optional, Dict, Any, List

from indicators import IndicatorResult
from data_feed import Candle
from engines import EngineResult

logger = logging.getLogger("bot_a.engine.A5")


class EngineA5:
    """A5 — Bollinger/Keltner Squeeze Release engine."""

    def __init__(self, config: Any):
        self.config = config
        self.squeeze_window = int(config.A5_SQUEEZE_WINDOW)
        self.vol_breakout_mult = float(config.A5_VOL_BREAKOUT_MULT)

    def _rolling_squeeze_threshold(self, history: Optional[List[Candle]]) -> Optional[float]:
        """Lower-quartile BB width from the configured completed-candle lookback."""
        if not history:
            return None
        closes = np.asarray([float(bar.close) for bar in history], dtype=float)
        widths = []
        period = 20
        start = max(period, len(closes) - self.squeeze_window)
        for end in range(start, len(closes) + 1):
            window = closes[end - period:end]
            mean = float(np.mean(window))
            if mean > 0:
                width = 4.0 * float(np.std(window)) / mean
                if np.isfinite(width) and width > 0:
                    widths.append(width)
        minimum = max(5, min(self.squeeze_window, 10))
        if len(widths) < minimum:
            return None
        return float(np.percentile(widths, 25))

    def _detect_release(self, indicators: IndicatorResult,
                        prev_indicators: Optional[IndicatorResult],
                        history: Optional[List[Candle]]) -> Optional[str]:
        """Detect expansion after a prior low-width volatility regime."""
        if prev_indicators is None:
            return None
        threshold = self._rolling_squeeze_threshold(history)
        if threshold is None:
            return None
        current_width = float(indicators.bb_width)
        previous_width = float(prev_indicators.bb_width)
        rel_volume = float(indicators.rel_volume)
        roc_5 = float(indicators.roc_5)
        if not all(np.isfinite(v) for v in (current_width, previous_width, rel_volume, roc_5)):
            return None
        was_squeezed = 0 < previous_width <= threshold
        released = current_width > previous_width * 1.5 and current_width > threshold
        if not was_squeezed or not released or rel_volume <= self.vol_breakout_mult:
            return None
        if roc_5 > 0:
            return "LONG"
        if roc_5 < 0:
            return "SHORT"
        return None
    def evaluate(self, candle: Candle, indicators: IndicatorResult,
                 prev_indicators: Optional[IndicatorResult] = None,
                 history: Optional[List[Candle]] = None) -> Optional[EngineResult]:
        """Evaluate A5 Squeeze Release."""
        try:
            direction = self._detect_release(indicators, prev_indicators, (history or [])[:-1])

            if direction is None:
                return None

            score = 7.5

            if indicators.rel_volume > 2.0:
                score = min(score + 1.0, 10.0)

            details = (
                f"A5 Squeeze Release: direction={direction}, "
                f"rel_vol={indicators.rel_volume:.2f}, "
                f"bb_width={indicators.bb_width:.4f}"
            )

            timestamp = int(candle.timestamp)
            threshold = self._get_threshold(direction)

            return EngineResult(
                engine_name="A5",
                symbol=candle.symbol,
                direction=direction,
                candle_time=timestamp,
                threshold=threshold,
                score=score,
                conditions_met=True,
                details=details,
                timestamp=timestamp,
            )

        except Exception as e:
            logger.error("A5 evaluation error: %s", e, exc_info=True)
            return None

    def _get_threshold(self, direction: str) -> float:
        """Get threshold for the given direction."""
        base = float(os.environ.get("DEFAULT_ALERT_THRESHOLD", "7"))
        return base
