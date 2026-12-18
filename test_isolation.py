"""Structural and isolation tests for Delta Momentum Hunter."""
from pathlib import Path

from config import Config
from engines import EngineSuite
from orchestrator import Orchestrator

EXPECTED = ('A1', 'A2', 'A5', 'A8')


def test_only_expected_engines_are_loaded():
    suite = EngineSuite(Config())
    actual = tuple(type(engine).__name__.replace("Engine", "") for engine in suite.engines)
    assert actual == EXPECTED


def test_orchestrator_families_are_scoped_to_this_bot():
    members = set().union(*Orchestrator.FAMILIES.values())
    assert members == set(EXPECTED)
    assert all(set(group).issubset(set(EXPECTED)) for group in Orchestrator.FAMILIES.values())


def test_only_this_bots_engine_files_are_packaged():
    root = Path(__file__).parent
    actual = {p.stem.upper().replace("ENGINES_", "") for p in root.glob("engines_a*.py")}
    assert actual == set(EXPECTED)


def test_primary_timeframe_is_five_minutes():
    assert Config().PRIMARY_TIMEFRAME == "5m"


def test_runtime_files_are_local_to_project():
    root = Path(__file__).parent
    for name in ("config.py", "engines.py", "orchestrator.py", "data_feed.py",
                 "indicators.py", "state_store.py", "telegram_alerts.py", "bot_momentum.py"):
        assert (root / name).is_file()


def test_state_store_path_is_unique_to_this_bot():
    assert Config().SQLITE_PATH == "/tmp/delta_momentum_hunter_state.sqlite"


def test_engine_suite_has_no_foreign_engine_imports():
    source = (Path(__file__).parent / "engines.py").read_text()
    for engine in ('A3', 'A4', 'A6', 'A7'):
        assert f"engines_{engine.lower()}" not in source


def test_non_five_minute_timeframe_is_rejected():
    import pytest
    with pytest.raises(ValueError):
        Config(PRIMARY_TIMEFRAME="15m")
