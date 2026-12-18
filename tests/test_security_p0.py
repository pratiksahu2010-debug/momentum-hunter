from types import SimpleNamespace

import pytest

from config import validate_security_config


GOOD_SECRET = "a-unique-random-secret-value-at-least-32-bytes"


def test_feedback_secret_is_required_and_long_enough():
    with pytest.raises(ValueError, match="TELEGRAM_HMAC_SECRET"):
        validate_security_config(SimpleNamespace(TELEGRAM_HMAC_SECRET="", RUN_SECRET_KEY=""))

    with pytest.raises(ValueError, match="TELEGRAM_HMAC_SECRET"):
        validate_security_config(
            SimpleNamespace(TELEGRAM_HMAC_SECRET="change-this-secret", RUN_SECRET_KEY="")
        )

    with pytest.raises(ValueError, match="TELEGRAM_HMAC_SECRET"):
        validate_security_config(
            SimpleNamespace(TELEGRAM_HMAC_SECRET="short", RUN_SECRET_KEY="")
        )


def test_strong_feedback_secret_is_accepted_and_run_secret_is_optional():
    validate_security_config(
        SimpleNamespace(TELEGRAM_HMAC_SECRET=GOOD_SECRET, RUN_SECRET_KEY="")
    )


def test_configured_run_secret_must_also_be_strong():
    with pytest.raises(ValueError, match="RUN_SECRET_KEY"):
        validate_security_config(
            SimpleNamespace(
                TELEGRAM_HMAC_SECRET=GOOD_SECRET,
                RUN_SECRET_KEY="weak",
            )
        )


def test_run_endpoint_is_disabled_without_run_secret(monkeypatch):
    import bot_momentum

    monkeypatch.delenv("RUN_SECRET_KEY", raising=False)
    client = bot_momentum.create_app().test_client()

    response = client.post("/run")

    assert response.status_code == 404
    assert response.get_json()["status"] == "disabled"


def test_run_endpoint_rejects_missing_or_invalid_bearer_token(monkeypatch):
    import bot_momentum

    monkeypatch.setenv("RUN_SECRET_KEY", GOOD_SECRET)
    client = bot_momentum.create_app().test_client()

    assert client.post("/run").status_code == 401
    assert client.post(
        "/run", headers={"Authorization": "Bearer wrong-secret"}
    ).status_code == 401


def test_run_endpoint_accepts_valid_bearer_token(monkeypatch):
    import bot_momentum

    monkeypatch.setenv("RUN_SECRET_KEY", GOOD_SECRET)
    monkeypatch.setattr(bot_momentum, "run_cycle", lambda: True)
    client = bot_momentum.create_app().test_client()

    response = client.post(
        "/run", headers={"Authorization": f"Bearer {GOOD_SECRET}"}
    )

    assert response.status_code == 200
    assert response.get_json()["status"] == "cycle complete"
