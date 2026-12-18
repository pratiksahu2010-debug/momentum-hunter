"""Tests for the 60-core + 20 dynamic momentum universe."""
from bot_momentum import _rank_dynamic_symbols


def test_dynamic_ranking_combines_momentum_and_liquidity():
    products = [
        {"symbol": "CORE", "turnover_usd": 9000},
        {"symbol": "MOMO", "turnover_usd": 100},
        {"symbol": "BALANCED", "turnover_usd": 700},
        {"symbol": "LIQUID", "turnover_usd": 1000},
    ]
    tickers = {
        "MOMO": {"open": "100", "close": "120"},
        "BALANCED": {"open": "100", "close": "115"},
        "LIQUID": {"open": "100", "close": "105"},
    }

    selected = _rank_dynamic_symbols(
        products, tickers, {"CORE"},
        lambda product: product["turnover_usd"], 2,
    )

    assert selected == ["MOMO", "BALANCED"]
    assert "CORE" not in selected


def test_dynamic_ranking_skips_symbols_without_liquidity():
    products = [
        {"symbol": "NO_LIQUIDITY", "turnover_usd": 0},
        {"symbol": "VALID", "turnover_usd": 100},
    ]
    tickers = {
        "NO_LIQUIDITY": {"open": "100", "close": "150"},
        "VALID": {"open": "100", "close": "110"},
    }

    selected = _rank_dynamic_symbols(
        products, tickers, set(),
        lambda product: product["turnover_usd"], 20,
    )

    assert selected == ["VALID"]


def test_dynamic_ranking_respects_requested_limit():
    products = [
        {"symbol": f"SYM{i}", "turnover_usd": 100 + i}
        for i in range(5)
    ]
    tickers = {
        f"SYM{i}": {"open": "100", "close": str(101 + i)}
        for i in range(5)
    }

    selected = _rank_dynamic_symbols(
        products, tickers, set(),
        lambda product: product["turnover_usd"], 0,
    )

    assert selected == []
