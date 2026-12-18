"""Smoke tests for the Gunicorn WSGI application."""
from bot_momentum import create_app


def test_health_returns_ok_200():
    response = create_app().test_client().get("/health")
    assert response.status_code == 200
    assert response.get_json()["status"] == "ok"


def test_ping_returns_empty_200():
    response = create_app().test_client().get("/ping")
    assert response.status_code == 200
    assert response.data == b""


def test_stats_is_protected_when_secret_is_not_configured(monkeypatch):
    monkeypatch.delenv("STATS_SECRET_KEY", raising=False)
    response = create_app().test_client().get("/stats?key=anything")
    assert response.status_code == 401
