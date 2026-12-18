import json
from types import SimpleNamespace

import pytest

from config import Config
from telegram_alerts import TelegramAlerts
from backtest import BacktestConfig, BacktestEngine


def _config(**overrides):
    values = dict(
        TELEGRAM_BOT_TOKEN="token", TELEGRAM_CHAT_ID="chat",
        TELEGRAM_HMAC_SECRET="x" * 48,
        FEEDBACK_BASE_URL="https://momentum-hunter-4rtr.onrender.com/fb",
        MAX_HOLDING_CANDLES=288,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_retry_message_preserves_and_formats_risk_levels(monkeypatch):
    monkeypatch.delenv("FEEDBACK_BASE_URL", raising=False)
    client = TelegramAlerts(_config())
    captured = {}

    class Response:
        status_code = 200
        text = ""

    def fake_post(url, json, timeout):
        captured.update(json)
        return Response()

    monkeypatch.setattr("telegram_alerts.requests.post", fake_post)
    assert client.send_raw({
        "symbol": "BTCUSD", "engine_name": "A1", "direction": "LONG",
        "score": 8.0, "threshold": 7, "candle_time": 1800,
        "indicators_ctx": {
            "entry_price": 100, "risk_sl": 99, "risk_tp": 102,
            "risk_reward_ratio": 2,
        },
    })
    assert "Entry:" in captured["text"]
    assert "Stop-loss:" in captured["text"]
    assert "Take-profit (2R):" in captured["text"]


def test_feedback_url_rejects_non_https(monkeypatch):
    monkeypatch.setenv("FEEDBACK_BASE_URL", "http://bad.example/fb")
    client = TelegramAlerts(_config())
    with pytest.raises(ValueError, match="HTTPS"):
        client._feedback_url()


def test_config_rejects_invalid_feedback_url():
    with pytest.raises(ValueError, match="FEEDBACK_BASE_URL"):
        Config(FEEDBACK_BASE_URL="http://bad.example/fb")


def test_max_holding_exit_applies_adverse_slippage():
    engine = BacktestEngine(BacktestConfig(fee_rate=0.0, slippage_bps=10.0), None, None, None)
    signal = SimpleNamespace(
        symbol="BTCUSD", engine_name="A1", direction="LONG",
        indicators_ctx={"entry_price": 100.0, "risk_sl": 90.0, "risk_tp": 120.0},
    )
    bar = SimpleNamespace(timestamp=900, open=100.0, high=101.0, low=99.0, close=100.0)
    trade = engine._simulate_trade(signal, 100.0, 600, [bar])
    assert trade.exit_reason == "max_holding"
    assert trade.exit_price < 100.0



def test_feedback_get_is_preview_safe_and_post_records_vote(monkeypatch):
    import bot_momentum

    saved = []
    class Signed:
        @staticmethod
        def _verify_signature(payload, signature):
            return payload == {"sid": "BTCUSD_A1_LONG_1800", "v": "good_entry", "ts": 1797600000} and signature == "valid"

    monkeypatch.setattr(bot_momentum, "telegram", Signed())
    monkeypatch.setattr(
        bot_momentum, "state_store",
        SimpleNamespace(save_feedback=lambda sid, vote: saved.append((sid, vote)))
    )
    monkeypatch.setattr("time.time", lambda: 1797600001)
    client = bot_momentum.create_app().test_client()
    params = {"sid": "BTCUSD_A1_LONG_1800", "v": "good_entry", "ts": "1797600000", "sig": "valid"}

    preview = client.get("/fb", query_string=params)
    assert preview.status_code == 200
    assert b"Confirm feedback" in preview.data
    assert saved == []

    submitted = client.post("/fb", data=params)
    assert submitted.status_code == 200
    assert saved == [("BTCUSD_A1_LONG_1800", "good_entry")]


def test_feedback_rejects_invalid_url_path(monkeypatch):
    monkeypatch.setenv("FEEDBACK_BASE_URL", "https://example.com/not-feedback")
    client = TelegramAlerts(_config())
    with pytest.raises(ValueError, match="/fb"):
        client._feedback_url()
