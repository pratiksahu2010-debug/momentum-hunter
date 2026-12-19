"""Signal aggregation, direction arbitration and entry-quality assessment."""
import logging
import math
from datetime import datetime, timezone
from typing import List, Dict, Any
from dataclasses import dataclass, field

from engines import EngineResult

logger = logging.getLogger("momentum.orchestrator")


@dataclass
class AggregatedResult:
    """Consolidated result from independent engines."""
    symbol: str
    candle_time: int
    signals: List[EngineResult] = field(default_factory=list)
    combined_score: float = 0.0
    engine_attribution: List[str] = field(default_factory=list)
    rejection_reasons: List[str] = field(default_factory=list)


class Orchestrator:
    """Aggregate only threshold-qualified evidence and assess entry location."""

    FAMILIES = {
        "Momentum": {'A1'},
        "VolumeImpulse": {'A2', 'A8'},
        "VolatilityMeanRev": {'A5'},
    }
    # A conflict smaller than this is not a defensible directional edge.
    CONFLICT_MARGIN = 0.75

    def __init__(self, config: Any, engines: Any, indicators: Any):
        self.config = config
        self.engines = engines
        self.indicators = indicators
        self.threshold = float(config.DEFAULT_ALERT_THRESHOLD)

    @staticmethod
    def _qualified(result: EngineResult) -> bool:
        """Defend the aggregation boundary against malformed/weak engine output."""
        try:
            score = float(result.score)
            threshold = float(result.threshold)
            return (
                result.direction in ("LONG", "SHORT")
                and bool(result.conditions_met)
                and math.isfinite(score)
                and math.isfinite(threshold)
                and 0.0 <= score <= 10.0
                and score >= threshold
            )
        except (TypeError, ValueError, AttributeError):
            return False

    @classmethod
    def _direction_strength(cls, results: List[EngineResult]) -> float:
        """Blend best engine with mean evidence; correlated engines don't stack."""
        by_family: Dict[str, List[float]] = {}
        for result in results:
            family = next(
                (name for name, members in cls.FAMILIES.items()
                 if result.engine_name in members),
                result.engine_name,
            )
            by_family.setdefault(family, []).append(float(result.score))

        # First average engines within each family, then average families so
        # A1+A7 cannot count twice as much as an independent family.
        family_scores = [sum(scores) / len(scores) for scores in by_family.values()]
        if not family_scores:
            return 0.0
        best = max(family_scores)
        mean = sum(family_scores) / len(family_scores)
        return 0.70 * best + 0.30 * mean

    @staticmethod
    def _entry_assessment(ctx: Dict[str, Any], direction: str) -> Dict[str, Any]:
        """Measure entry stretch from existing candle/ATR/VWAP data; no new indicators."""
        candle = ctx.get("candle")
        ind = ctx.get("indicators")
        result = {"entry_quality": None, "vwap_distance_atr": None,
                  "candle_body_atr": None, "entry_flags": []}
        if candle is None or ind is None:
            result["entry_flags"].append("entry_metrics_unavailable")
            return result

        try:
            atr = float(ind.atr)
            vwap = float(ind.vwap)
            body = abs(float(candle.close) - float(candle.open))
            if not math.isfinite(atr) or atr <= 0:
                result["entry_flags"].append("atr_unavailable")
                return result

            body_atr = body / atr
            result["candle_body_atr"] = round(body_atr, 2)
            if math.isfinite(vwap) and vwap > 0:
                distance = abs(float(candle.close) - vwap) / atr
                result["vwap_distance_atr"] = round(distance, 2)
            else:
                distance = None
                result["entry_flags"].append("vwap_unavailable")

            # This is a diagnostic quality score, not an additional indicator
            # veto. Extreme extension is flagged for the alert and outcome audit.
            quality = 10.0
            if distance is not None:
                if distance > 3.0:
                    quality -= 3.0
                    result["entry_flags"].append("very_extended_from_vwap")
                elif distance > 2.0:
                    quality -= 1.5
                    result["entry_flags"].append("extended_from_vwap")
            if body_atr > 1.5:
                quality -= 2.0
                result["entry_flags"].append("large_signal_candle")
            elif body_atr > 1.0:
                quality -= 1.0
                result["entry_flags"].append("expanded_signal_candle")

            close_location = float(ind.close_location)
            if math.isfinite(close_location):
                directional_close = close_location if direction == "LONG" else -close_location
                if directional_close < 0.0:
                    quality -= 2.0
                    result["entry_flags"].append("close_against_direction")
                elif directional_close < 0.25:
                    quality -= 1.0
                    result["entry_flags"].append("weak_directional_close")

            result["entry_quality"] = round(max(0.0, min(10.0, quality)), 1)
            return result
        except (TypeError, ValueError, AttributeError, OverflowError):
            result["entry_flags"].append("entry_metrics_invalid")
            return result

    @staticmethod
    def _entry_exhaustion(assessment: Dict[str, Any], direction: str,
                          config: Any) -> Dict[str, Any]:
        """Return an auditable, direction-aware exhaustion decision.

        Missing metrics fail open for signal availability but remain visible in
        entry_flags; the engine's existing indicator and risk checks still apply.
        """
        if direction not in ("LONG", "SHORT"):
            return {"rejected": True, "reason": "invalid_direction"}
        vwap_distance = assessment.get("vwap_distance_atr")
        body_atr = assessment.get("candle_body_atr")
        max_vwap = float(getattr(config, f"ENTRY_MAX_VWAP_ATR_{direction}", 3.0))
        max_body = float(getattr(config, f"ENTRY_MAX_BODY_ATR_{direction}", 1.5))
        extreme_vwap = float(getattr(config, "ENTRY_EXTREME_VWAP_ATR", 5.0))
        extreme = vwap_distance is not None and vwap_distance > extreme_vwap
        joint = (
            vwap_distance is not None and body_atr is not None
            and vwap_distance > max_vwap and body_atr > max_body
        )
        return {
            "rejected": bool(extreme or joint),
            "reason": (
                f"entry_exhaustion_{direction.lower()}:vwap={vwap_distance},"
                f"body_atr={body_atr},limits={max_vwap}/{max_body},extreme={extreme}"
                if extreme or joint else None
            ),
            "vwap_limit_atr": max_vwap,
            "body_limit_atr": max_body,
            "extreme_vwap_limit_atr": extreme_vwap,
        }

    @staticmethod
    def _risk_levels(ctx: Dict[str, Any], direction: str, config: Any = None) -> Dict[str, Any]:
        """Build one structural stop and one fixed 2R target from completed 5m candles.

        The swing is the stop authority. ATR only supplies the configurable
        structural buffer and optional (disabled-by-default) sanity cap; it
        never widens a close stop or rejects a wide stop unless the user opts in.
        """
        if direction not in ("LONG", "SHORT"):
            return {"valid": False, "reason": "invalid_direction"}
        try:
            lookback = int(getattr(config, "RISK_LOOKBACK_CANDLES", 10))
            min_history = int(getattr(config, "RISK_MIN_HISTORY_CANDLES", 5))
            buffer_atr = float(getattr(config, "RISK_STOP_BUFFER_ATR", 0.2))
            max_stop_atr = float(getattr(config, "RISK_MAX_STOP_ATR", 0.0))
            if not 3 <= lookback <= 100 or not 3 <= min_history <= lookback:
                return {"valid": False, "reason": "invalid_risk_lookback_configuration"}
            if (not math.isfinite(buffer_atr) or not 0 <= buffer_atr <= 2
                    or not math.isfinite(max_stop_atr) or max_stop_atr < 0):
                return {"valid": False, "reason": "invalid_risk_atr_configuration"}

            candle = ctx.get("candle")
            indicators = ctx.get("indicators")
            if candle is None or indicators is None:
                return {"valid": False, "reason": "risk_context_unavailable"}
            candle_time = int(candle.timestamp)
            history = list(ctx.get("history") or [])
            prior = sorted(
                (bar for bar in history if int(bar.timestamp) < candle_time),
                key=lambda bar: int(bar.timestamp),
            )[-lookback:]
            if len(prior) < min_history:
                return {"valid": False, "reason": "insufficient_prior_candles_for_structural_stop"}

            entry = float(candle.close)
            atr = float(indicators.atr)
            if not all(math.isfinite(value) and value > 0 for value in (entry, atr)):
                return {"valid": False, "reason": "invalid_entry_or_atr"}
            for bar in prior:
                if not all(math.isfinite(float(value)) and float(value) > 0
                           for value in (bar.low, bar.high)):
                    return {"valid": False, "reason": "invalid_prior_candle_prices"}

            buffer = buffer_atr * atr
            pivots = []
            for index in range(1, len(prior) - 1):
                previous_bar, pivot_bar, next_bar = prior[index - 1:index + 2]
                if direction == "LONG":
                    if float(pivot_bar.low) <= float(previous_bar.low) and float(pivot_bar.low) <= float(next_bar.low):
                        pivots.append(float(pivot_bar.low))
                else:
                    if float(pivot_bar.high) >= float(previous_bar.high) and float(pivot_bar.high) >= float(next_bar.high):
                        pivots.append(float(pivot_bar.high))

            if direction == "LONG":
                swing = pivots[-1] if pivots else min(float(bar.low) for bar in prior[-5:])
                stop = swing - buffer
                risk_distance = entry - stop
                if risk_distance <= 0:
                    return {"valid": False, "reason": "invalid_long_swing_structure"}
                target = entry + 2.0 * risk_distance
            else:
                swing = pivots[-1] if pivots else max(float(bar.high) for bar in prior[-5:])
                stop = swing + buffer
                risk_distance = stop - entry
                if risk_distance <= 0:
                    return {"valid": False, "reason": "invalid_short_swing_structure"}
                target = entry - 2.0 * risk_distance

            if max_stop_atr > 0 and risk_distance > max_stop_atr * atr:
                return {
                    "valid": False,
                    "reason": "structural_stop_exceeds_configured_atr_cap",
                    "risk_atr_multiple": risk_distance / atr,
                    "risk_max_stop_atr": max_stop_atr,
                }
            if not all(math.isfinite(value) and value > 0 for value in (stop, target, risk_distance)):
                return {"valid": False, "reason": "non_positive_or_non_finite_risk_level"}

            return {
                "valid": True, "entry_price": entry, "risk_sl": stop,
                "risk_tp": target, "risk_reward_ratio": 2.0,
                "risk_distance": risk_distance, "risk_atr_multiple": risk_distance / atr,
                "risk_swing_reference": swing, "risk_buffer": buffer,
                "risk_buffer_atr": buffer_atr,
                "risk_lookback_candles": len(prior),
                "risk_max_stop_atr": max_stop_atr,
                "entry_candle_time": candle_time,
                "risk_state": "open", "risk_processed_through": candle_time,
                "risk_realized_r": 0.0, "risk_events": [],
            }
        except (TypeError, ValueError, AttributeError, OverflowError):
            return {"valid": False, "reason": "risk_calculation_failed"}

    def aggregate(self, engine_results: List[EngineResult], ctx: Dict[str, Any]) -> AggregatedResult:
        symbol = ctx.get("symbol", "unknown")
        candle_time = int(ctx.get("timestamp", 0) or 0)
        agg = AggregatedResult(symbol=symbol, candle_time=candle_time)
        if not engine_results:
            return agg

        qualified = [r for r in engine_results if self._qualified(r)]
        rejected_count = len(engine_results) - len(qualified)
        if rejected_count:
            agg.rejection_reasons.append(
                f"{rejected_count} engine result(s) failed condition/threshold/finite-score validation"
            )
        if not qualified:
            agg.rejection_reasons.append("No engine reached its individual threshold")
            return agg

        long_results = [r for r in qualified if r.direction == "LONG"]
        short_results = [r for r in qualified if r.direction == "SHORT"]
        if long_results and short_results:
            long_strength = self._direction_strength(long_results)
            short_strength = self._direction_strength(short_results)
            margin = abs(long_strength - short_strength)
            logger.warning(
                "Directional conflict %s %s: LONG=%.2f SHORT=%.2f margin=%.2f",
                symbol, candle_time, long_strength, short_strength, margin,
            )
            if margin < self.CONFLICT_MARGIN:
                agg.rejection_reasons.append(
                    f"Ambiguous directional conflict (LONG={long_strength:.2f}, "
                    f"SHORT={short_strength:.2f}, margin={margin:.2f})"
                )
                return agg
            direction_results = long_results if long_strength > short_strength else short_results
        else:
            direction_results = long_results or short_results

        direction = direction_results[0].direction
        # One average per independent evidence family; no additive score inflation.
        family_scores: Dict[str, List[float]] = {}
        for result in direction_results:
            family = next(
                (name for name, members in self.FAMILIES.items()
                 if result.engine_name in members),
                result.engine_name,
            )
            family_scores.setdefault(family, []).append(float(result.score))
        family_means = [sum(values) / len(values) for values in family_scores.values()]
        combined_score = round(sum(family_means) / len(family_means), 1)
        assessment = self._entry_assessment(ctx, direction)
        risk = self._risk_levels(ctx, direction, self.config)
        if not risk.get("valid"):
            reason = risk.get("reason", "risk_levels_unavailable")
            agg.rejection_reasons.append(f"Risk plan rejected: {reason}")
            logger.info("Risk plan rejected %s %s: %s", symbol, direction, reason)
            return agg


        # Direction-specific exhaustion guard: reject joint stretch, not ordinary impulse.
        exhaustion = self._entry_exhaustion(assessment, direction, self.config)
        if exhaustion["rejected"]:
            agg.rejection_reasons.append(exhaustion["reason"])
            logger.info(
                "Entry exhaustion rejected %s %s: %s",
                symbol, direction, exhaustion["reason"],
            )
            return agg

        # Keep entry quality separate from setup strength. Do not mutate engine
        # result objects: other diagnostics and attribution may still reference them.
        attribution = [r.engine_name for r in direction_results]
        detail_parts = [str(r.details) for r in direction_results if r.details]
        entry_text = (
            f"Entry quality={assessment['entry_quality']}/10; "
            f"VWAP distance={assessment['vwap_distance_atr']} ATR; "
            f"signal body={assessment['candle_body_atr']} ATR; "
            f"flags={','.join(assessment['entry_flags']) or 'none'}"
        )
        representative = max(direction_results, key=lambda r: float(r.score))
        consolidated = EngineResult(
            engine_name="+".join(attribution),
            symbol=representative.symbol,
            direction=direction,
            candle_time=representative.candle_time,
            threshold=representative.threshold,
            score=combined_score,
            conditions_met=True,
            details=("Independent-family evidence: " + ", ".join(sorted(family_scores))
                     + ". " + entry_text + ". " + " | ".join(detail_parts)),
            timestamp=representative.timestamp,
            indicators_ctx={
                "entry_price": float(ctx["candle"].close),
                "entry_high": float(ctx["candle"].high),
                "entry_low": float(ctx["candle"].low),
                "entry_atr": (
                    float(ctx["indicators"].atr)
                    if math.isfinite(float(ctx["indicators"].atr)) else None
                ),
                "entry_vwap": (
                    float(ctx["indicators"].vwap)
                    if math.isfinite(float(ctx["indicators"].vwap)) else None
                ),
                "entry_close_location": (
                    float(ctx["indicators"].close_location)
                    if math.isfinite(float(ctx["indicators"].close_location)) else None
                ),
                "entry_candle_time": int(ctx["candle"].timestamp),
                "entry_direction": direction,
                "timeframe": "5m",
                **{key: value for key, value in risk.items() if key != "valid"},
            },
        )
        agg.signals = [consolidated]
        agg.combined_score = combined_score
        agg.engine_attribution = attribution
        logger.info(
            "Signal qualified %s %s score=%.1f entry_quality=%s families=%s engines=%s",
            symbol, direction, combined_score, assessment["entry_quality"],
            sorted(family_scores), attribution,
        )
        return agg

    def format_alert(self, aggregated: AggregatedResult) -> str:
        if not aggregated.signals:
            return ""
        signal = aggregated.signals[0]
        direction_emoji = "🟢 LONG" if signal.direction == "LONG" else "🔴 SHORT"
        tv_symbol = f"DELTAIN:{aggregated.symbol}.P"
        tv_link = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"
        when = datetime.fromtimestamp(
            aggregated.candle_time, tz=timezone.utc
        ).strftime("%Y-%m-%d %H:%M:%S")
        return "\n".join([
            f"{direction_emoji} Signal for {aggregated.symbol}",
            f"Setup strength: {aggregated.combined_score:.1f}/10",
            f"Engines: {', '.join(aggregated.engine_attribution)}",
            f"Time (UTC): {when}",
            f"Entry: {signal.indicators_ctx.get('entry_price', 0):.8g} | SL: {signal.indicators_ctx.get('risk_sl', 0):.8g}",
            f"TP (2R): {signal.indicators_ctx.get('risk_tp', 0):.8g}",
            f"Risk/Reward: 1:{signal.indicators_ctx.get('risk_reward_ratio', 2.0):g}",
            "",
            f"🔗 [Open TradingView Chart]({tv_link})",
            f"\nDetails: {signal.details}",
        ])


def create_orchestrator(config: Any, engines: Any, indicators: Any) -> Orchestrator:
    return Orchestrator(config, engines, indicators)
