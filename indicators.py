"""
indicators.py — Deterministic technical indicators.

All indicators work on completed candles only. No lookahead in indicators,
pivots, levels, resampling or backtests. Higher-timeframe candles must be
complete. Enforces indicator warm-up requirements, NaN/zero-range handling,
and validates OHLCV.

Indicators implemented (all deterministic, no randomness):
- ATR (Average True Range)
- ROC (Rate of Close)
- EMA (Exponential Moving Average)
- VWAP (Volume Weighted Average Price, UTC-based)
- BB (Bollinger Bands)
- Candle body/close location measures
- Volume-based measures
"""

import numpy as np
import pandas as pd
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
import logging

logger = logging.getLogger("bot_a.indicators")


# --- Typed models ---

@dataclass
class IndicatorResult:
    """Container for all indicator values for a given candle."""
    atr: float          # Average True Range
    roc_5: float        # 5-period rate of close
    roc_10: float       # 10-period rate of close
    ema_9: float        # 9-period EMA
    ema_21: float       # 21-period EMA
    bb_upper: float     # Bollinger Band upper
    bb_middle: float    # Bollinger Band middle (SMA)
    bb_lower: float     # Bollinger Band lower
    bb_width: float     # BB width (upper-lower)
    bb_percent: float   # BB %B position
    vwap: float         # Volume Weighted Average Price (UTC day-to-current)
    candle_body: float  # Candle body = close - open
    candle_range: float # Candle range = high - low
    close_location: float # Close location within range: (close-open)/range
    rel_volume: float   # Relative volume (volume vs MA volume)
    typical_price: float # (high + low + close) / 3
    atr_pct: float      # ATR as % of price


@dataclass
class CandleSet:
    """A window of completed candles for indicator warm-up."""
    candles: Dict[int, Any]  # timestamp -> Candle object
    timestamps: List[int]    # sorted list of timestamps


class IndicatorSuite:
    """Compute all technical indicators for a symbol given candle data."""

    def __init__(self, config: Any):
        self.config = config
        # Warm-up requirements: minimum candles needed before indicators are valid
        self.min_warmup = 100  # minimum candles for full indicator validity
        # Typical BB period
        self.bb_period = 20
        self.bb_std = 2.0
        # EMA fast/slow periods
        self.ema_fast = 9
        self.ema_slow = 21
        # ROC periods
        self.roc_short = 5
        self.roc_medium = 10
        self.roc_5 = self.roc_short
        self.roc_10 = self.roc_medium

    def compute_all(self, symbol: str, candle: Any, candle_history: Optional[List[Any]] = None) -> IndicatorResult:
        """Compute all indicators for a single candle with its history.

        Must be called with a window of historical candles available.
        Returns IndicatorResult with all values.
        """
        # Get the candle history window
        candle_history = candle_history or self._get_candle_history(symbol, candle.timestamp)
        if candle_history is None or len(candle_history) < self.min_warmup:
            # Return NaN-filled result; engines should check for validity
            logger.warning("Insufficient warm-up candles for %s at %s", symbol, candle.timestamp)
            return self._nan_result()

        # Convert to pandas Series for efficient computation
        closes = np.array([c.close for c in candle_history])
        highs = np.array([c.high for c in candle_history])
        lows = np.array([c.low for c in candle_history])
        opens = np.array([c.open for c in candle_history])
        volumes = np.array([c.volume for c in candle_history])

        # --- ATR (Average True Range) ---
        # Include gaps versus the previous candle close; preserve existing 14-bar SMA.
        previous_closes = np.roll(closes, 1)
        tr = np.maximum.reduce((
            highs - lows,
            np.abs(highs - previous_closes),
            np.abs(lows - previous_closes),
        ))
        tr[0] = highs[0] - lows[0]
        atr = float(np.mean(tr[-14:]))

        # --- ROC (Rate of Close) ---
        # Compare with exactly N completed candles earlier.
        roc_5 = (closes[-1] / closes[-1 - self.roc_5] - 1) * 100 if len(closes) > self.roc_5 else np.nan
        roc_10 = (closes[-1] / closes[-1 - self.roc_10] - 1) * 100 if len(closes) > self.roc_10 else np.nan

        # --- EMA ---
        ema_9 = self._ema(closes, self.ema_fast)
        ema_21 = self._ema(closes, self.ema_slow)

        # --- Bollinger Bands ---
        middle = self._sma(closes, self.bb_period)
        std = np.std(closes[-self.bb_period:])
        bb_upper = middle + (std * self.bb_std)
        bb_lower = middle - (std * self.bb_std)
        bb_width = (bb_upper - bb_lower) / middle if middle != 0 else np.nan
        bb_percent = (closes[-1] - bb_lower) / (bb_upper - bb_lower) if (bb_upper - bb_lower) != 0 else np.nan

        # --- VWAP (UTC day anchored) ---
        typical_price = (highs + lows + closes) / 3
        utc_day_start = int(candle.timestamp) - (int(candle.timestamp) % 86400)
        timestamps = np.asarray([int(item.timestamp) for item in candle_history])
        today_mask = timestamps >= utc_day_start
        day_volume = volumes[today_mask]
        day_tpv = typical_price[today_mask] * day_volume
        total_day_volume = float(np.sum(day_volume))
        vwap = float(np.sum(day_tpv) / total_day_volume) if total_day_volume > 0 else np.nan

        # --- Candle body/range measures ---
        candle_body = candle.close - candle.open
        candle_range = candle.high - candle.low
        # Close location: where close sits within the range [0, 1]
        if candle.range > 0:
            close_location = (candle.close - candle.open) / candle.range
        else:
            close_location = np.nan  # zero-range candle

        # --- Relative volume ---
        # Compare current candle volume to average of previous candles
        if len(volumes) >= 20:
            avg_volume = np.mean(volumes[-20:-1])  # exclude current
            rel_volume = candle.volume / avg_volume if avg_volume > 0 else 0.0
        else:
            rel_volume = candle.volume / np.mean(volumes) if np.mean(volumes) > 0 else 0.0

        # --- Typical price ---
        typical_price_val = (candle.high + candle.low + candle.close) / 3

        # --- ATR as % of price ---
        atr_pct = atr / candle.close if candle.close > 0 else np.nan

        return IndicatorResult(
            atr=atr,
            roc_5=roc_5,
            roc_10=roc_10,
            ema_9=ema_9,
            ema_21=ema_21,
            bb_upper=bb_upper,
            bb_middle=middle,
            bb_lower=bb_lower,
            bb_width=bb_width,
            bb_percent=bb_percent,
            vwap=vwap,
            candle_body=candle_body,
            candle_range=candle_range,
            close_location=close_location,
            rel_volume=rel_volume,
            typical_price=typical_price_val,
            atr_pct=atr_pct,
        )

    def _get_candle_history(self, symbol: str, current_timestamp: int) -> Optional[List[Any]]:
        """Get candle history window for indicator computation.

        In a real implementation, this would retrieve candles from the data feed.
        For now, returns None to signal that the caller must provide history.
        """
        # The caller (bot_a.py or engines) should pass candle history already
        # This is a placeholder - actual implementation depends on integration
        return None

    @staticmethod
    def _sma(values: np.ndarray, period: int) -> float:
        """Simple Moving Average."""
        if len(values) < period:
            return np.nan
        return float(np.mean(values[-period:]))

    @staticmethod
    def _ema(values: np.ndarray, period: int) -> float:
        """Exponential Moving Average using pandas-style weighting."""
        if len(values) < period:
            return np.nan
        # Apply recursive EMA across available history, including the current
        # completed candle (the previous loop accidentally omitted the latest).
        k = 2.0 / (period + 1.0)
        ema = float(values[0])
        for value in values[1:]:
            ema = float(value) * k + ema * (1.0 - k)
        return float(ema)

    @staticmethod
    def _nan_result() -> IndicatorResult:
        """Return a result filled with NaN values for when indicators aren't valid."""
        import math
        nan = float("nan")
        return IndicatorResult(
            atr=nan, roc_5=nan, roc_10=nan, ema_9=nan, ema_21=nan,
            bb_upper=nan, bb_middle=nan, bb_lower=nan, bb_width=nan,
            bb_percent=nan, vwap=nan, candle_body=nan, candle_range=nan,
            close_location=nan, rel_volume=nan, typical_price=nan,
            atr_pct=nan,
        )

    @staticmethod
    def validate_candle(candle: Any) -> bool:
        """Validate finite, internally consistent OHLCV without rejecting flat prints.

        A zero-range candle is valid market data. The scanner separately skips
        it as a signal trigger while retaining it in historical context.
        """
        try:
            import math
            if candle is None:
                return False
            values = (
                float(candle.open), float(candle.high), float(candle.low),
                float(candle.close), float(candle.volume),
            )
            if not all(math.isfinite(value) for value in values):
                return False
            open_, high, low, close, volume = values
            if min(open_, high, low, close) <= 0 or volume < 0:
                return False
            if high < low or open_ < low or open_ > high:
                return False
            if close < low or close > high:
                return False
            return True
        except (TypeError, ValueError, AttributeError, OverflowError):
            return False
