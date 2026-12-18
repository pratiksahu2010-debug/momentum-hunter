"""Gunicorn WSGI entry point for Delta Momentum Hunter."""
from bot_momentum import create_app, start_background_worker

app = create_app()
start_background_worker()
