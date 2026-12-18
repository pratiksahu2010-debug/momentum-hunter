"""Selected original engine regressions plus shared backtest safety tests."""
from datetime import datetime, timezone
from dataclasses import replace
import time

from config import Config
from data_feed import Candle
from indicators import IndicatorResult, IndicatorSuite
from backtest import BacktestConfig, BacktestEngine
from engines import EngineSuite
from engines_a1 import EngineA1
from engines_a2 import EngineA2
from engines_a5 import EngineA5
from engines_a8 import EngineA8


def indicators(**overrides):
    values = dict(atr=10.0, roc_5=4.0, roc_10=5.0, ema_9=1000.0, ema_21=999.0, bb_upper=1010.0, bb_middle=1000.0, bb_lower=990.0, bb_width=0.04, bb_percent=0.8, vwap=999.0, candle_body=10.0, candle_range=16.0, close_location=0.7, rel_volume=2.0, typical_price=1000.0, atr_pct=0.01)
    values.update(overrides)
    return IndicatorResult(**values)

def candle(ts, open_=1000.0, high=1005.0, low=995.0, close=1002.0, volume=100.0, symbol='BTCUSD'):
    return Candle(ts, open_, high, low, close, volume, symbol)

def test_a1_uses_price_displacement_over_atr():
    cfg = Config()
    engine = EngineA1(cfg)
    bar = candle(300, open_=990, high=1005, low=989, close=1000)
    result = engine.evaluate(bar, indicators())
    assert result is not None
    assert result.direction == 'LONG'
    assert 'displacement_atr=3.85' in result.details

def test_a2_min_body_pct_is_percent_of_price():
    cfg = Config()
    engine = EngineA2(cfg)
    bar = candle(300, open_=1000, high=1008, low=999, close=1007)
    result = engine.evaluate(bar, indicators(candle_body=7.0, candle_range=9.0, close_location=7.0 / 9.0, rel_volume=2.1))
    assert result is not None and result.conditions_met
    small = candle(300, open_=1000, high=1002, low=999, close=1001)
    assert engine.evaluate(small, indicators(candle_body=1.0, candle_range=2.0, close_location=0.5, rel_volume=2.1)) is None

def test_a5_uses_configured_rolling_window_not_fixed_width():
    engine = EngineA5(Config())
    start = int(time.time()) // 86400 * 86400
    history = []
    for i in range(80):
        close = 1000.0 + i % 7 * 0.2 + i * 0.01
        history.append(candle(start + i * 300, close - 0.1, close + 0.2, close - 0.2, close))
    threshold = engine._rolling_squeeze_threshold(history)
    assert threshold is not None and threshold > 0

def test_a8_reads_daily_baseline_from_daily_candles_argument():
    engine = EngineA8(Config())
    current_day = int(time.time()) // 86400 * 86400
    daily = [candle(current_day - i * 86400, 100, 110, 90, 100, 100) for i in range(1, 21)]
    ranges = engine._get_daily_ranges([], current_day + 300, daily)
    assert len(ranges) == 20
    assert all((value == 20 for value in ranges))

def test_backtest_uses_next_open_and_counts_partial_exit_conservatively():
    cfg = Config()
    suite = EngineSuite(cfg)
    indicator_suite = IndicatorSuite(cfg)
    backtester = BacktestEngine(BacktestConfig(), None, suite, indicator_suite)
    signal = type('Signal', (), {'symbol': 'BTCUSD', 'engine_name': 'A1', 'direction': 'LONG', 'indicators_ctx': {'entry_price': 100.0, 'entry_atr': 1.0, 'risk_sl': 98.0, 'risk_tp1': 102.0, 'risk_tp2': 104.0}})()
    future = [candle(600, 100, 102.5, 99.5, 102.0), candle(900, 102, 105.0, 101.0, 104.0)]
    trade = backtester._simulate_trade(signal, 100.0, 600, future, [])
    assert trade is not None
    assert trade.entry_price > 100.0
    assert trade.exit_reason in ('tp2', 'backtest_end_after_tp1', 'sl_after_tp1')
    assert trade.fees_paid > 0
    assert trade.pnl_after_fees < trade.pnl_pct

def test_backtest_stop_first_when_stop_and_target_hit_same_bar():
    cfg = Config()
    suite = EngineSuite(cfg)
    indicator_suite = IndicatorSuite(cfg)
    backtester = BacktestEngine(BacktestConfig(), None, suite, indicator_suite)
    signal = type('Signal', (), {'symbol': 'BTCUSD', 'engine_name': 'A3', 'direction': 'LONG', 'indicators_ctx': {'entry_price': 100.0, 'entry_atr': 1.0, 'risk_sl': 98.0, 'risk_tp1': 102.0, 'risk_tp2': 104.0}})()
    both_hit = candle(600, 100, 103, 97, 101)
    trade = backtester._simulate_trade(signal, 100.0, 600, [both_hit], [])
    assert trade is not None
    assert trade.exit_reason == 'sl_stop_first'
    assert trade.pnl_after_fees < 0

def test_backtest_metrics_compound_equity_and_split_direction():
    cfg = Config()
    backtester = BacktestEngine(BacktestConfig(), None, EngineSuite(cfg), IndicatorSuite(cfg))
    first = type('TradeRow', (), {'pnl_after_fees': 0.1, 'exit_time': 1, 'symbol': 'BTCUSD', 'entry_time': 0, 'engine_name': 'A1', 'direction': 'LONG'})()
    second = type('TradeRow', (), {'pnl_after_fees': -0.05, 'exit_time': 2, 'symbol': 'BTCUSD', 'entry_time': 1, 'engine_name': 'A3', 'direction': 'SHORT'})()
    metrics = backtester._compute_metrics([first, second])
    assert metrics['total_trades'] == 2
    assert metrics['direction_metrics']['LONG']['trades'] == 1
    assert metrics['direction_metrics']['SHORT']['trades'] == 1
    assert metrics['max_drawdown_pct'] > 0

def test_backtest_fetches_both_resolutions_in_one_async_session():

    class FakeFeed:

        def __init__(self):
            self.calls = []
            self.closed = False

        async def fetch_candle_history(self, symbol, interval, start, end):
            self.calls.append(interval)
            return [candle(start, 100, 101, 99, 100)]

        async def close(self):
            self.closed = True
    cfg = Config()
    feed = FakeFeed()
    backtester = BacktestEngine(BacktestConfig(), feed, EngineSuite(cfg), IndicatorSuite(cfg))
    five, daily = backtester._await(backtester._fetch_pair_async('BTCUSD', 300, 86400, 172800))
    assert len(five) == 1 and len(daily) == 1
    assert feed.calls == ['5m', '1d']
    assert feed.closed

def test_a8_refuses_partial_developing_utc_day_range():
    engine = EngineA8(Config())
    engine._get_daily_ranges = lambda *args: [20.0] * engine.compare_last
    day_start = int(time.time()) // 86400 * 86400
    history = [candle(day_start + 3600 + i * 300, 100, 103, 99, 102) for i in range(20)]
    current = candle(day_start + 9600, 102, 110, 101, 109)
    assert engine.evaluate(current, history + [current]) is None
