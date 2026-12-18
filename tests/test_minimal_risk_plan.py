from types import SimpleNamespace

from orchestrator import Orchestrator
from backtest import BacktestConfig, BacktestEngine


def _bar(timestamp, low=99.5, high=100.5, open_=100.0, close=100.0):
    return SimpleNamespace(
        timestamp=timestamp, low=low, high=high, open=open_, close=close
    )


def _risk_context(direction):
    candle = _bar(3000, low=99.5, high=100.5, open_=100.0, close=100.0)
    history = [_bar(ts, low=99.5, high=100.5) for ts in range(0, 3000, 300)]
    indicators = SimpleNamespace(atr=1.0)
    return {"candle": candle, "history": history, "indicators": indicators}


def test_long_risk_plan_has_one_2r_target():
    risk = Orchestrator._risk_levels(_risk_context("LONG"), "LONG")
    assert risk["valid"] is True
    assert risk["entry_price"] == 100.0
    assert risk["risk_sl"] == 99.0
    assert risk["risk_tp"] == 102.0
    assert risk["risk_reward_ratio"] == 2.0
    assert risk["entry_candle_time"] == 3000
    assert "risk_tp1" not in risk and "risk_tp2" not in risk


def test_short_risk_plan_has_one_2r_target():
    risk = Orchestrator._risk_levels(_risk_context("SHORT"), "SHORT")
    assert risk["valid"] is True
    assert risk["entry_price"] == 100.0
    assert risk["risk_sl"] == 101.0
    assert risk["risk_tp"] == 98.0
    assert risk["risk_reward_ratio"] == 2.0
    assert "risk_tp1" not in risk and "risk_tp2" not in risk


def test_structural_stop_wider_than_limit_is_rejected():
    ctx = _risk_context("LONG")
    ctx["history"] = [_bar(ts, low=97.0, high=100.5) for ts in range(0, 3000, 300)]
    risk = Orchestrator._risk_levels(ctx, "LONG")
    assert risk["valid"] is False
    assert risk["reason"] == "structural_stop_wider_than_1.5_atr"


def test_backtest_single_target_and_stop_first_on_ambiguous_candle():
    engine = BacktestEngine(BacktestConfig(fee_rate=0.0, slippage_bps=0.0), None, None, None)
    signal = SimpleNamespace(
        symbol="BTCUSD",
        engine_name="A1",
        direction="LONG",
        indicators_ctx={
            "entry_price": 100.0,
            "risk_sl": 99.0,
            "risk_tp": 102.0,
            "risk_reward_ratio": 2.0,
        },
    )
    target_bar = _bar(3300, low=99.5, high=102.5, open_=100.0, close=102.0)
    trade = engine._simulate_trade(signal, 100.0, 3300, [target_bar])
    assert trade.exit_reason == "tp_2r"
    assert trade.pnl_after_fees > 0

    ambiguous_bar = _bar(3600, low=98.5, high=102.5, open_=100.0, close=101.0)
    ambiguous = engine._simulate_trade(signal, 100.0, 3600, [ambiguous_bar])
    assert ambiguous.exit_reason == "sl"
    assert ambiguous.pnl_after_fees < 0
