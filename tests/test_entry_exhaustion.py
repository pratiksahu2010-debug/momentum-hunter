"""Regression tests for direction-aware exhaustion-aware entry qualification."""
from types import SimpleNamespace

from orchestrator import Orchestrator


def cfg(**overrides):
    values = {
        "ENTRY_MAX_VWAP_ATR_LONG": 3.0,
        "ENTRY_MAX_VWAP_ATR_SHORT": 3.0,
        "ENTRY_MAX_BODY_ATR_LONG": 1.5,
        "ENTRY_MAX_BODY_ATR_SHORT": 1.5,
        "ENTRY_EXTREME_VWAP_ATR": 5.0,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def assessment(vwap, body):
    return {"vwap_distance_atr": vwap, "candle_body_atr": body}


def test_normal_impulse_is_not_rejected_when_only_one_metric_is_high():
    assert not Orchestrator._entry_exhaustion(
        assessment(3.4, 1.2), "LONG", cfg()
    )["rejected"]
    assert not Orchestrator._entry_exhaustion(
        assessment(2.4, 1.8), "SHORT", cfg()
    )["rejected"]


def test_joint_vwap_and_body_extension_is_rejected_for_both_directions():
    assert Orchestrator._entry_exhaustion(
        assessment(3.1, 1.6), "LONG", cfg()
    )["rejected"]
    assert Orchestrator._entry_exhaustion(
        assessment(3.1, 1.6), "SHORT", cfg()
    )["rejected"]


def test_extreme_vwap_extension_is_rejected_even_without_large_body():
    assert Orchestrator._entry_exhaustion(
        assessment(5.1, 0.5), "LONG", cfg()
    )["rejected"]


def test_long_and_short_limits_are_independently_configurable():
    settings = cfg(ENTRY_MAX_VWAP_ATR_LONG=2.5, ENTRY_MAX_VWAP_ATR_SHORT=4.0)
    assert Orchestrator._entry_exhaustion(
        assessment(2.8, 1.6), "LONG", settings
    )["rejected"]
    assert not Orchestrator._entry_exhaustion(
        assessment(2.8, 1.6), "SHORT", settings
    )["rejected"]


def test_missing_metrics_fail_open_and_remain_observable():
    result = Orchestrator._entry_exhaustion(
        assessment(None, 2.0), "LONG", cfg()
    )
    assert not result["rejected"]


def test_invalid_direction_fails_closed():
    assert Orchestrator._entry_exhaustion(
        assessment(1.0, 1.0), "FLAT", cfg()
    )["rejected"]
