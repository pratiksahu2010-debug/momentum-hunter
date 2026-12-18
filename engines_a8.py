"""
engines_a8.py — A8: Daily Range Expansion engine.

Compare developing UTC daily range with prior 20 completed daily ranges by
default. Detect a fresh expansion event, not every candle within the same expansion.

From Bot A doc:
"A8 — Daily Range Expansion: Compare developing UTC daily range with prior 20
completed daily ranges by default. Detect a fresh expansion event, not every
candle within the same expansion."
"""

import logging
import os
from typing import Optional, Dict, Any, List
from datetime import datetime, timezone, timedelta

from indicators import IndicatorResult
from data_feed import Candle
from engines import EngineResult

logger = logging.getLogger("bot_a.engine.A8")


class EngineA8:
    """A8 — Daily Range Expansion engine."""

    def __init__(self, config: Any):
        self.config = config
        self.compare_last = int(config.A8_COMPARE_LAST)
        self.fresh_expansion = str(config.A8_FRESH_EXPANSION).lower() == "true"

    def _get_daily_ranges(self, candles: List[Candle], target_ts: int,
                          daily_candles: Optional[List[Candle]] = None) -> List[float]:
        """Get prior daily ranges from dedicated 1d bars or complete 5m days."""
        try:
            target_utc = datetime.fromtimestamp(target_ts, tz=timezone.utc)
            day_start = target_utc.replace(hour=0, minute=0, second=0, microsecond=0)

            source_candles = daily_candles if daily_candles is not None else candles
            ranges = []
            for i in range(1, self.compare_last + 1):
                prev_day_start = day_start - timedelta(days=i)
                prev_day_start_ts = int(prev_day_start.timestamp())
                prev_day_end_ts = prev_day_start_ts + 86400

                # Use the selected source: dedicated 1d bars when supplied,
                # otherwise aggregate the 5m history for that UTC date.
                day_candles = [
                    c for c in source_candles
                    if prev_day_start_ts <= c.timestamp < prev_day_end_ts
                ]

                # Dedicated 1d bars are already complete daily aggregates.
                # When falling back to 5m bars, retain the strict 274/288 test.
                if daily_candles is not None:
                    if not day_candles:
                        logger.debug("A8: Missing daily bar for %s", prev_day_start.date())
                        continue
                elif len(day_candles) < 274:
                    logger.debug(
                        "A8: Incomplete historical UTC day %s (%d/288 candles)",
                        prev_day_start.date(), len(day_candles)
                    )
                    continue

                day_high = max(c.high for c in day_candles)
                day_low = min(c.low for c in day_candles)
                ranges.append(day_high - day_low)

            return ranges

        except Exception as e:
            logger.error("A8 daily range computation error: %s", e, exc_info=True)
            return []

    def evaluate(self, candle: Candle, all_candles: List[Candle],
                 daily_candles: Optional[List[Candle]] = None) -> Optional[EngineResult]:
        """Evaluate A8 Daily Range Expansion using completed daily baseline bars."""
        try:
            hist_ranges = self._get_daily_ranges(all_candles, candle.timestamp, daily_candles)

            if len(hist_ranges) < self.compare_last:
                logger.debug(
                    "A8: Insufficient complete daily ranges (%d/%d); refusing partial baseline",
                    len(hist_ranges), self.compare_last
                )
                return None

            target_utc = datetime.fromtimestamp(candle.timestamp, tz=timezone.utc)
            day_start = target_utc.replace(hour=0, minute=0, second=0, microsecond=0)
            day_start_ts = int(day_start.timestamp())

            current_day_candles = [
                c for c in all_candles
                if day_start_ts <= c.timestamp <= candle.timestamp
            ]

            if (
                not current_day_candles
                or min(c.timestamp for c in current_day_candles) > day_start_ts + 300
            ):
                logger.debug("A8: Incomplete developing UTC-day range; refusing partial range")
                return None

            current_high = max(c.high for c in current_day_candles)
            current_low = min(c.low for c in current_day_candles)
            current_range = current_high - current_low

            avg_hist_range = sum(hist_ranges) / len(hist_ranges)
            max_hist_range = max(hist_ranges)

            expansion_mult = 1.5
            is_expanded = current_range > avg_hist_range * expansion_mult

            if self.fresh_expansion and len(current_day_candles) > 1:
                prev_candles = current_day_candles[:-1]
                prev_high = max(c.high for c in prev_candles)
                prev_low = min(c.low for c in prev_candles)
                prev_range = prev_high - prev_low

                if prev_range > avg_hist_range * expansion_mult:
                    logger.debug("A8: Not fresh — previous candle range was already expanded")
                    return None

            if not is_expanded:
                return None

            # Range expansion alone is not directional. Require price to be
            # on the correct side of the UTC day open and making progress
            # versus the previous completed 5m close.
            day_open = current_day_candles[0].open
            previous = next(
                (bar for bar in reversed(all_candles)
                 if int(bar.timestamp) < int(candle.timestamp)),
                None,
            )
            if previous is None:
                return None
            if candle.close > day_open and candle.close > previous.close:
                direction = "LONG"
            elif candle.close < day_open and candle.close < previous.close:
                direction = "SHORT"
            else:
                return None

            if current_range > max_hist_range:
                score = 9.0
            else:
                score = 6.0 + (current_range / (avg_hist_range * expansion_mult) - 1.0) * 5.0
                score = min(score, 10.0)

            details = (
                f"A8 Daily Range Expansion: dir={direction}, current={current_range:.4f}, "
                f"avg_hist={avg_hist_range:.4f}, max_hist={max_hist_range:.4f}, "
                f"ratio={current_range/avg_hist_range:.2f}x"
            )

            timestamp = int(candle.timestamp)
            threshold = self._get_threshold(direction)

            return EngineResult(
                engine_name="A8",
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
            logger.error("A8 evaluation error: %s", e, exc_info=True)
            return None

    def _get_threshold(self, direction: str) -> float:
        """Get threshold for the given direction."""
        base = float(os.environ.get("DEFAULT_ALERT_THRESHOLD", "7"))
        return base
