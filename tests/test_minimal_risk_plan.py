from types import SimpleNamespace

import pytest

from config import Config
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


def test_long_risk_plan_uses_structural_stop_without_atr_floor_and_one_2r_target():
    risk = Orchestrator._risk_levels(_risk_context("LONG"), "LONG")
    assert risk["valid"] is True
    assert risk["entry_price"] == 100.0
    assert risk["risk_sl"] == pytest.approx(99.3)
    assert risk["risk_tp"] == pytest.approx(101.4)
    assert risk["risk_distance"] == pytest.approx(0.7)
    assert risk["risk_reward_ratio"] == 2.0
    assert risk["entry_candle_time"] == 3000
    assert "risk_tp1" not in risk and "risk_tp2" not in risk


def test_short_risk_plan_uses_structural_stop_and_one_2r_target():
    risk = Orchestrator._risk_levels(_risk_context("SHORT"), "SHORT")
    assert risk["valid"] is True
    assert risk["entry_price"] == 100.0
    assert risk["risk_sl"] == pytest.approx(100.7)
    assert risk["risk_tp"] == pytest.approx(98.6)
    assert risk["risk_reward_ratio"] == 2.0
    assert "risk_tp1" not in risk and "risk_tp2" not in risk


def test_wide_structural_stop_is_allowed_when_optional_atr_cap_is_disabled():
    ctx = _risk_context("LONG")
    ctx["history"] = [_bar(ts, low=97.0, high=100.5) for ts in range(0, 3000, 300)]
    risk = Orchestrator._risk_levels(ctx, "LONG")
    assert risk["valid"] is True
    assert risk["risk_sl"] == pytest.approx(96.8)
    assert risk["risk_distance"] == pytest.approx(3.2)
    assert risk["risk_tp"] == pytest.approx(106.4)


def test_optional_atr_cap_rejects_only_when_explicitly_enabled():
    ctx = _risk_context("LONG")
    ctx["history"] = [_bar(ts, low=97.0, high=100.5) for ts in range(0, 3000, 300)]
    policy = SimpleNamespace(
        RISK_LOOKBACK_CANDLES=10,
        RISK_MIN_HISTORY_CANDLES=5,
        RISK_STOP_BUFFER_ATR=0.2,
        RISK_MAX_STOP_ATR=1.5,
    )
    risk = Orchestrator._risk_levels(ctx, "LONG", policy)
    assert risk["valid"] is False
    assert risk["reason"] == "structural_stop_exceeds_configured_atr_cap"


def test_risk_lookback_and_buffer_are_configurable():
    ctx = _risk_context("LONG")
    policy = SimpleNamespace(
        RISK_LOOKBACK_CANDLES=5,
        RISK_MIN_HISTORY_CANDLES=5,
        RISK_STOP_BUFFER_ATR=0.0,
        RISK_MAX_STOP_ATR=0.0,
    )
    risk = Orchestrator._risk_levels(ctx, "LONG", policy)
    assert risk["valid"] is True
    assert risk["risk_lookback_candles"] == 5
    assert risk["risk_buffer"] == 0.0
    assert risk["risk_sl"] == pytest.approx(99.5)
    assert risk["risk_tp"] == pytest.approx(101.0)


def test_risk_configuration_rejects_invalid_ranges():
    try:
        Config(RISK_LOOKBACK_CANDLES=2)
    except ValueError as exc:
        assert "RISK_LOOKBACK_CANDLES" in str(exc)
    else:
        raise AssertionError("invalid risk lookback should be rejected")

    try:
        Config(RISK_MIN_HISTORY_CANDLES=11, RISK_LOOKBACK_CANDLES=10)
    except ValueError as exc:
        assert "RISK_MIN_HISTORY_CANDLES" in str(exc)
    else:
        raise AssertionError("minimum history above lookback should be rejected")

    try:
        Config(RISK_STOP_BUFFER_ATR=-0.1)
    except ValueError as exc:
        assert "RISK_STOP_BUFFER_ATR" in str(exc)
    else:
        raise AssertionError("negative ATR buffer should be rejected")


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
