"""Run an offline historical replay against Delta Exchange public candle history.

Example:
    python run_backtest.py --days 30 --symbols BTCUSD,ETHUSD,SOLUSD
"""
import argparse
import csv
import json
import logging
import os
from dataclasses import asdict
from datetime import datetime, timezone

from config import get_config
from data_feed import DataFeed
from engines import EngineSuite
from indicators import IndicatorSuite
from orchestrator import create_orchestrator
from backtest import BacktestConfig, BacktestEngine

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def main():
    parser = argparse.ArgumentParser(description="Delta Momentum Hunter historical replay")
    parser.add_argument("--days", type=int, default=30, help="Lookback days (default: 30)")
    parser.add_argument("--symbols", default="BTCUSD,ETHUSD,SOLUSD",
                        help="Comma-separated Delta symbols")
    parser.add_argument("--all-configured", action="store_true",
                        help="Use the full configured symbol universe")
    parser.add_argument("--group", choices=("momentum",),
                        default="momentum", help="This bot's isolated engine group only")
    parser.add_argument("--engines", default="",
                        help="Optional comma-separated engine override, e.g. A1,A2")
    parser.add_argument("--output", default="backtest-results",
                        help="Directory for summary JSON and trade CSV")
    parser.add_argument("--fee-rate", type=float, default=0.0004,
                        help="Fee fraction per side, default 0.0004")
    parser.add_argument("--slippage-bps", type=float, default=2.0,
                        help="Adverse slippage per fill in basis points")
    args = parser.parse_args()

    if args.days < 2:
        parser.error("--days must be at least 2")
    if args.fee_rate < 0 or args.slippage_bps < 0:
        parser.error("fees and slippage cannot be negative")

    config = get_config()
    symbols = (
        list(config.DEFAULT_SYMBOLS[:config.MAX_SYMBOLS])
        if args.all_configured
        else list(dict.fromkeys(s.strip().upper() for s in args.symbols.split(",") if s.strip()))
    )
    if not symbols:
        parser.error("at least one symbol is required")

    end_time = int(datetime.now(timezone.utc).timestamp())
    start_time = end_time - args.days * 86400
    allowed_engines = ('A1', 'A2', 'A5', 'A8')
    selected_engines = (
        [name.strip().upper() for name in args.engines.split(",") if name.strip()]
        if args.engines else list(allowed_engines)
    )
    if not selected_engines or any(name not in allowed_engines for name in selected_engines):
        parser.error("This independent bot accepts only: " + ", ".join(allowed_engines))
    indicators = IndicatorSuite(config)
    engines = EngineSuite(config)
    orchestrator = create_orchestrator(config, engines, indicators)
    backtester = BacktestEngine(
        BacktestConfig(
            fee_rate=args.fee_rate,
            slippage_bps=args.slippage_bps,
            min_warmup_candles=indicators.min_warmup,
            engine_names=selected_engines,
        ),
        DataFeed(config),
        engines,
        indicators,
        orchestrator,
    )

    result = backtester.run(symbols, start_time, end_time)
    os.makedirs(args.output, exist_ok=True)
    summary_path = os.path.join(args.output, "summary.json")
    trades_path = os.path.join(args.output, "trades.csv")

    with open(summary_path, "w", encoding="utf-8") as handle:
        json.dump({
            "period": result["period"],
            "symbols": symbols,
            "config": result["config"],
            "metrics": result["metrics"],
            "symbol_errors": result["symbol_errors"],
        }, handle, indent=2, allow_nan=False)

    trades = [asdict(trade) for trade in result["trades"]]
    fieldnames = list(TradeFieldNames)
    with open(trades_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for trade in trades:
            trade["indicators_at_entry"] = json.dumps(trade["indicators_at_entry"], sort_keys=True)
            writer.writerow(trade)

    print(json.dumps({
        "summary_file": summary_path,
        "trades_file": trades_path,
        "symbols": symbols,
        "selected_engines": selected_engines or [f"A{i}" for i in range(1, 9)],
        "metrics": result["metrics"],
        "symbol_errors": result["symbol_errors"],
    }, indent=2, allow_nan=False))


TradeFieldNames = (
    "symbol", "engine_name", "direction", "entry_time", "entry_price",
    "exit_time", "exit_price", "exit_reason", "pnl_pct", "pnl_after_fees",
    "max_favorable_pct", "max_adverse_pct", "duration_candles", "fees_paid",
    "indicators_at_entry", "feedback",
)


if __name__ == "__main__":
    main()
