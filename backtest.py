"""No-lookahead historical replay for Delta Momentum Hunter.

Signals are evaluated on completed 5m candles and filled at the next candle open.
Fees and adverse slippage are charged on every executed side. Ambiguous intrabar
stop/target ordering is resolved conservatively: stop first.
"""
import asyncio
import inspect
import logging
import math
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import numpy as np

from data_feed import Candle
from indicators import IndicatorSuite
from engines import EngineSuite
from orchestrator import create_orchestrator

logger = logging.getLogger("bot_a.backtest")


@dataclass
class BacktestConfig:
    fee_rate: float = 0.0004
    slippage_bps: float = 2.0
    time_stop_candles: int = 8
    min_warmup_candles: int = 100
    max_holding_candles: int = 288
    engine_names: Optional[List[str]] = None


@dataclass
class Trade:
    symbol: str
    engine_name: str
    direction: str
    entry_time: int
    entry_price: float
    exit_time: int
    exit_price: float
    exit_reason: str
    pnl_pct: float
    pnl_after_fees: float
    max_favorable_pct: float
    max_adverse_pct: float
    duration_candles: int
    fees_paid: float
    indicators_at_entry: Dict[str, Any]
    feedback: Optional[str] = None


class BacktestEngine:
    """Replay the production indicator -> engines -> orchestrator path."""

    def __init__(self, config: BacktestConfig, data_feed: Any, engines: Any,
                 indicators: Any, orchestrator: Any = None):
        self.config = config
        self.data_feed = data_feed
        self.engines = engines
        self.indicators = indicators
        runtime_config = (
            getattr(engines, "config", None)
            or getattr(indicators, "config", None)
        )
        self.orchestrator = orchestrator
        if self.orchestrator is None and runtime_config is not None and engines is not None and indicators is not None:
            self.orchestrator = create_orchestrator(runtime_config, engines, indicators)

    def _await(self, value):
        if not inspect.isawaitable(value):
            return value
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(value)
        raise RuntimeError("BacktestEngine.run is synchronous; call it outside an active event loop")

    async def _fetch_pair_async(self, symbol: str, five_start: int, daily_start: int,
                                end: int):
        """Fetch both resolutions in one event loop and close the shared HTTP session."""
        async def maybe_await(value):
            return await value if inspect.isawaitable(value) else value

        async def fetch_chunked(interval: str, start: int, finish: int):
            seconds = {"5m": 300, "1d": 86400}[interval]
            chunk_span = seconds * 1000
            cursor = (int(start) // seconds) * seconds
            finish = (int(finish) // seconds) * seconds
            collected = []
            while cursor <= finish:
                chunk_end = min(finish, cursor + chunk_span - seconds)
                rows = await maybe_await(
                    self.data_feed.fetch_candle_history(
                        symbol, interval, cursor, chunk_end
                    )
                )
                collected.extend(rows or [])
                cursor = chunk_end + seconds
            return collected

        try:
            five, daily = await asyncio.gather(
                fetch_chunked("5m", five_start, end),
                fetch_chunked("1d", daily_start, end),
            )
            return five, daily
        finally:
            close = getattr(self.data_feed, "close", None)
            if close is not None:
                await maybe_await(close())

    @staticmethod
    def _normalize_candles(rows, symbol: str, start: int, end: int,
                           interval: str) -> List[Candle]:
        seconds = {"5m": 300, "1d": 86400}[interval]
        deduped = {}
        for bar in rows or []:
            if (
                isinstance(bar, Candle)
                and int(start) <= int(bar.timestamp)
                and int(bar.timestamp) + seconds <= int(end)
                and IndicatorSuite.validate_candle(bar)
            ):
                deduped[int(bar.timestamp)] = bar
        return [deduped[key] for key in sorted(deduped)]

    def _fetch(self, symbol: str, interval: str, start: int, end: int) -> List[Candle]:
        rows = self._await(self.data_feed.fetch_candle_history(symbol, interval, start, end))
        rows = list(rows or [])
        rows.sort(key=lambda item: int(item.timestamp))
        deduped = {}
        for bar in rows:
            if (
                isinstance(bar, Candle)
                and int(start) <= int(bar.timestamp) <= int(end)
                and IndicatorSuite.validate_candle(bar)
            ):
                deduped[int(bar.timestamp)] = bar
        return [deduped[key] for key in sorted(deduped)]

    def run(self, symbols: List[str], start_time: int, end_time: int) -> Dict[str, Any]:
        if end_time <= start_time:
            raise ValueError("end_time must be later than start_time")
        all_trades: List[Trade] = []
        symbol_errors = {}
        for symbol in dict.fromkeys(symbols):
            try:
                logger.info("Backtesting %s", symbol)
                all_trades.extend(self._backtest_symbol(symbol, start_time, end_time))
            except Exception as exc:
                logger.exception("Backtest failed for %s", symbol)
                symbol_errors[symbol] = str(exc)
        all_trades.sort(key=lambda trade: (trade.exit_time, trade.symbol, trade.entry_time))
        return {
            "trades": all_trades,
            "metrics": self._compute_metrics(all_trades),
            "config": dict(vars(self.config)),
            "symbol_errors": symbol_errors,
            "period": {"start_time": start_time, "end_time": end_time},
        }

    def _backtest_symbol(self, symbol: str, start_time: int, end_time: int) -> List[Trade]:
        # Warmup candles are fetched before the requested measurement window.
        warmup_start = max(0, int(start_time) - self.config.min_warmup_candles * 300)
        day_start = (int(start_time) // 86400) * 86400
        daily_start = max(0, day_start - 35 * 86400)
        five_rows, daily_rows = self._await(
            self._fetch_pair_async(symbol, warmup_start, daily_start, end_time)
        )
        candles = self._normalize_candles(five_rows, symbol, warmup_start, end_time, "5m")
        daily = self._normalize_candles(daily_rows, symbol, daily_start, end_time, "1d")
        if len(candles) < self.config.min_warmup_candles + 2:
            logger.warning("Insufficient 5m history for %s: %d candles", symbol, len(candles))
            return []
        trades: List[Trade] = []
        next_available_index = self.config.min_warmup_candles

        for i in range(self.config.min_warmup_candles, len(candles) - 1):
            candle = candles[i]
            if candle.timestamp < start_time or i < next_available_index:
                continue
            history = candles[:i + 1]
            ind = self.indicators.compute_all(symbol, candle, history)
            if self._is_invalid_indicators(ind):
                continue
            previous_ind = None
            if len(history) > self.config.min_warmup_candles:
                previous_ind = self.indicators.compute_all(symbol, history[-2], history[:-1])
            ctx = {
                "candle": candle,
                "history": history,
                "indicators": ind,
                "previous_indicators": previous_ind,
                "daily_history": daily,
                "timestamp": int(candle.timestamp),
                "symbol": symbol,
            }
            engine_results = self.engines.evaluate_all(symbol, ctx)
            if self.config.engine_names:
                allowed = set(self.config.engine_names)
                engine_results = [
                    result for result in engine_results
                    if result.engine_name in allowed
                ]
            aggregate = self.orchestrator.aggregate(engine_results, ctx)
            if not aggregate.signals:
                continue

            signal = aggregate.signals[0]
            entry_candle = candles[i + 1]
            trade = self._simulate_trade(
                signal, entry_candle.open, entry_candle.timestamp,
                candles[i + 1:min(len(candles), i + 1 + self.config.max_holding_candles)],
                history,
            )
            if trade is not None:
                trades.append(trade)
                # Do not open overlapping positions on the same symbol.
                while next_available_index < len(candles) and candles[next_available_index].timestamp <= trade.exit_time:
                    next_available_index += 1
        return trades

    @staticmethod
    def _is_invalid_indicators(ind) -> bool:
        required = ("atr", "roc_5", "roc_10", "ema_9", "ema_21",
                    "bb_upper", "bb_lower", "vwap", "rel_volume")
        try:
            return any(not math.isfinite(float(getattr(ind, key))) for key in required)
        except (TypeError, ValueError, AttributeError):
            return True

    def _simulate_trade(self, signal: Any, entry_price: float, entry_time: int,
                        future_candles: List[Candle], prior_candles: List[Candle]) -> Optional[Trade]:
        """Simulate weighted partial exits using the orchestrator's structural risk plan."""
        ctx = dict(getattr(signal, "indicators_ctx", {}) or {})
        direction = signal.direction
        if direction not in ("LONG", "SHORT") or not future_candles or entry_price <= 0:
            return None
        atr = float(ctx.get("entry_atr") or 0.0)
        signal_entry = float(ctx.get("entry_price") or 0.0)
        stop = float(ctx.get("risk_sl") or 0.0)
        target1 = float(ctx.get("risk_tp1") or 0.0)
        target2 = float(ctx.get("risk_tp2") or 0.0)
        if not all(math.isfinite(v) and v > 0 for v in (atr, signal_entry, stop, target1, target2)):
            return None

        # Preserve the signal's risk distances but anchor all levels to the actual
        # next-open fill, preventing a gap from silently changing planned R.
        shift = entry_price - signal_entry
        stop += shift
        target1 += shift
        target2 += shift
        if direction == "LONG" and not (stop < entry_price < target1 < target2):
            return None
        if direction == "SHORT" and not (target2 < target1 < entry_price < stop):
            return None

        slip = self.config.slippage_bps / 10000.0
        entry_fill = entry_price * (1 + slip if direction == "LONG" else 1 - slip)
        remaining = 1.0
        realized_gross = 0.0
        exit_notional_weight = 0.0
        fees_fraction = self.config.fee_rate
        partial_done = False
        active_stop = stop
        max_favorable = 0.0
        max_adverse = 0.0
        exit_price = entry_price
        exit_time = entry_time
        exit_reason = "backtest_end"
        exited = False

        for j, bar in enumerate(future_candles):
            if direction == "LONG":
                favorable = (bar.high - entry_price) / entry_price
                adverse = (entry_price - bar.low) / entry_price
                stop_hit = bar.low <= active_stop
                target1_hit = not partial_done and bar.high >= target1
                target2_hit = partial_done and bar.high >= target2
            else:
                favorable = (entry_price - bar.low) / entry_price
                adverse = (bar.high - entry_price) / entry_price
                stop_hit = bar.high >= active_stop
                target1_hit = not partial_done and bar.low <= target1
                target2_hit = partial_done and bar.low <= target2

            max_favorable = max(max_favorable, favorable)
            max_adverse = max(max_adverse, adverse)

            # Conservative intrabar ordering: stop before any target.
            if stop_hit:
                raw_exit = min(bar.open, active_stop) if direction == "LONG" else max(bar.open, active_stop)
                exit_fraction = remaining
                fill = raw_exit * (1 - slip if direction == "LONG" else 1 + slip)
                leg_pnl = ((fill - entry_fill) / entry_fill if direction == "LONG"
                           else (entry_fill - fill) / entry_fill)
                realized_gross += exit_fraction * leg_pnl
                exit_notional_weight += exit_fraction * (fill / entry_fill)
                fees_fraction += self.config.fee_rate * exit_fraction * (fill / entry_fill)
                remaining = 0.0
                exit_price, exit_time = fill, bar.timestamp
                exit_reason = "sl_stop_first" if target1_hit or target2_hit else ("sl_after_tp1" if partial_done else "sl")
                exited = True
                break

            if target1_hit:
                fraction = min(0.40, remaining)
                fill = target1 * (1 - slip if direction == "LONG" else 1 + slip)
                leg_pnl = ((fill - entry_fill) / entry_fill if direction == "LONG"
                           else (entry_fill - fill) / entry_fill)
                realized_gross += fraction * leg_pnl
                exit_notional_weight += fraction * (fill / entry_fill)
                fees_fraction += self.config.fee_rate * fraction * (fill / entry_fill)
                remaining -= fraction
                partial_done = True
                # Alert policy moves the remaining stop to breakeven after TP1.
                active_stop = entry_price
                exit_price, exit_time, exit_reason = fill, bar.timestamp, "partial_tp1"
                # Do not assume the intrabar path reached TP2 after TP1.
                continue

            if target2_hit:
                fill = target2 * (1 - slip if direction == "LONG" else 1 + slip)
                leg_pnl = ((fill - entry_fill) / entry_fill if direction == "LONG"
                           else (entry_fill - fill) / entry_fill)
                realized_gross += remaining * leg_pnl
                exit_notional_weight += remaining * (fill / entry_fill)
                fees_fraction += self.config.fee_rate * remaining * (fill / entry_fill)
                remaining = 0.0
                exit_price, exit_time, exit_reason = fill, bar.timestamp, "tp2"
                exited = True
                break

            if j + 1 >= self.config.time_stop_candles and not partial_done:
                progress = (bar.close - entry_price if direction == "LONG"
                            else entry_price - bar.close)
                if progress < 0.5 * abs(entry_price - stop):
                    fill = bar.close * (1 - slip if direction == "LONG" else 1 + slip)
                    leg_pnl = ((fill - entry_fill) / entry_fill if direction == "LONG"
                               else (entry_fill - fill) / entry_fill)
                    realized_gross += remaining * leg_pnl
                    exit_notional_weight += remaining * (fill / entry_fill)
                    fees_fraction += self.config.fee_rate * remaining * (fill / entry_fill)
                    remaining = 0.0
                    exit_price, exit_time, exit_reason = fill, bar.timestamp, "time_stop"
                    exited = True
                    break

        if remaining > 0:
            bar = future_candles[-1]
            fill = bar.close * (1 - slip if direction == "LONG" else 1 + slip)
            leg_pnl = ((fill - entry_fill) / entry_fill if direction == "LONG"
                       else (entry_fill - fill) / entry_fill)
            realized_gross += remaining * leg_pnl
            exit_notional_weight += remaining * (fill / entry_fill)
            fees_fraction += self.config.fee_rate * remaining * (fill / entry_fill)
            exit_price, exit_time = fill, bar.timestamp
            exit_reason = "backtest_end" if not partial_done else "backtest_end_after_tp1"

        # Adverse slippage is already reflected in entry_fill and every exit fill.
        net_pnl = realized_gross - fees_fraction
        return Trade(
            symbol=signal.symbol,
            engine_name=signal.engine_name,
            direction=direction,
            entry_time=int(entry_time),
            entry_price=float(entry_fill),
            exit_time=int(exit_time),
            exit_price=float(exit_price),
            exit_reason=exit_reason,
            pnl_pct=float(realized_gross),
            pnl_after_fees=float(net_pnl),
            max_favorable_pct=float(max_favorable),
            max_adverse_pct=float(max_adverse),
            duration_candles=max(1, sum(1 for bar in future_candles if bar.timestamp <= exit_time)),
            fees_paid=float(fees_fraction),
            indicators_at_entry={
                key: value for key, value in ctx.items()
                if key.startswith("entry_") or key.startswith("risk_")
            },
        )

    def _compute_metrics(self, trades: List[Trade]) -> Dict[str, Any]:
        if not trades:
            return {"total_trades": 0, "win_count": 0, "loss_count": 0,
                    "win_rate": 0.0, "profit_factor": 0.0,
                    "net_expectancy_pct": 0.0, "max_drawdown_pct": 0.0,
                    "engine_metrics": {}, "symbol_metrics": {}, "direction_metrics": {}}

        def summarize(items):
            wins = [t for t in items if t.pnl_after_fees > 0]
            losses = [t for t in items if t.pnl_after_fees <= 0]
            gross_profit = sum(t.pnl_after_fees for t in wins)
            gross_loss = abs(sum(t.pnl_after_fees for t in losses))
            return {
                "trades": len(items),
                "wins": len(wins),
                "losses": len(losses),
                "win_rate": len(wins) / len(items),
                "net_pnl_pct_sum": sum(t.pnl_after_fees for t in items),
                "net_expectancy_pct": sum(t.pnl_after_fees for t in items) / len(items),
                "avg_win_pct": float(np.mean([t.pnl_after_fees for t in wins])) if wins else 0.0,
                "avg_loss_pct": float(np.mean([t.pnl_after_fees for t in losses])) if losses else 0.0,
                "profit_factor": gross_profit / gross_loss if gross_loss else (None if gross_profit else 0.0),
            }

        ordered = sorted(trades, key=lambda t: (t.exit_time, t.symbol, t.entry_time))
        equity, peak, max_dd = 1.0, 1.0, 0.0
        for trade in ordered:
            equity *= max(0.0, 1.0 + trade.pnl_after_fees)
            peak = max(peak, equity)
            if peak > 0:
                max_dd = max(max_dd, (peak - equity) / peak)

        by_engine, by_symbol, by_direction = {}, {}, {}
        for trade in trades:
            by_engine.setdefault(trade.engine_name, []).append(trade)
            by_symbol.setdefault(trade.symbol, []).append(trade)
            by_direction.setdefault(trade.direction, []).append(trade)
        summary = summarize(trades)
        summary.update({
            "total_trades": summary["trades"],
            "win_count": summary["wins"],
            "loss_count": summary["losses"],
            "avg_win_pct": summary["avg_win_pct"],
            "avg_loss_pct": summary["avg_loss_pct"],
            "max_drawdown_pct": max_dd,
            "engine_metrics": {key: summarize(value) for key, value in by_engine.items()},
            "symbol_metrics": {key: summarize(value) for key, value in by_symbol.items()},
            "direction_metrics": {key: summarize(value) for key, value in by_direction.items()},
        })
        return summary


def create_backtest_engine(config: Any, data_feed: Any, engines: Any,
                           indicators: Any, orchestrator: Any = None):
    """Factory retained for compatibility with existing callers."""
    return BacktestEngine(BacktestConfig(), data_feed, engines, indicators, orchestrator)
