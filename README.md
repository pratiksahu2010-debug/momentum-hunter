# Delta Momentum Hunter

Independent, signal-only Delta Exchange India bot.

## Strategy engines

- **A1** — Momentum Explosion
- **A2** — Volume Expansion + Price Impulse
- **A5** — Bollinger/Keltner Squeeze Release
- **A8** — Daily Range Expansion

## Independence guarantees

- This folder is a complete deployable project. It imports no code from the sibling bot or the original repository.
- Own entry point, engine suite, orchestrator, configuration, indicators, data feed, state store, Telegram sender, backtester, schema and tests.
- Only the engines listed above are loaded at runtime; unrelated engine modules are not included.
- Independent SQLite state path: `/tmp/delta_momentum_hunter_state.sqlite`.
- Use a dedicated Neon database URL for this bot. Do not point both bots at the same database.
- Configure this bot's own Telegram credentials and feedback base URL.
- Signal-only: no order placement or exchange trading credentials are used.
- Completed **5-minute candles only**. Config rejects other primary timeframes.

## Symbol universe and strategy preservation

The symbol universe contains 60 retained liquid core perpetual markets plus 20 rotating candidates selected every five minutes from all live Delta perpetuals. Dynamic candidates are ranked by 24-hour price momentum (65%) and liquidity/turnover percentile (35%), then pass through the existing completed-candle freshness, validity and warm-up checks. The original 38 configured fallback symbols remain unchanged; if product discovery is unavailable, the bot retains its last known universe, or uses the configured fallback on first boot. The active scan target is 80 symbols.

Engine implementation files are copied byte-for-byte from the supplied original project. The split changes engine selection and aggregation-family isolation, not the engine indicator thresholds or signal conditions.

## Local setup

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
pip install -r requirements.txt
cp .env.example .env
# Fill in credentials and a dedicated NEON_DB_URL
python bot_momentum.py
```

Run one scan: `python bot_momentum.py --once`

Historical replay: `python run_backtest.py --days 30 --all-configured`

## Environment

See `.env.example`. Each deployment must have its own `NEON_DB_URL`, `SQLITE_PATH`, Telegram credentials, `FEEDBACK_BASE_URL`, `STATS_SECRET_KEY`, and `REPORT_SECRET_KEY`. `PRIMARY_TIMEFRAME` must remain `5m`; `EVAL_INTERVAL` defaults to 300 seconds.

## Render deployment (Gunicorn)

Render runs one Gunicorn worker process so the scanner starts exactly once; four request threads serve health, feedback and diagnostics without blocking the scanner. The public HTTP surface is only for Render health checks and optional feedback/status endpoints; all trading signals are delivered through Telegram. Do not increase Gunicorn `--workers` above 1, because each worker would start a duplicate scanner.

Start command: `gunicorn --workers 1 --threads 4 --bind 0.0.0.0:$PORT --timeout 120 --access-logfile - --error-logfile - wsgi:app`

## Render endpoints

- `GET /ping` and `HEAD /ping`: empty HTTP 204, suitable for uptime checks.
- `GET /status`: worker readiness, last scan age, engine list and diagnostics.
- `POST /run`: manually trigger one scan.
- `GET /fb`: signed Telegram feedback endpoint.
- `GET /stats?key=...`: protected diagnostics.

`/ping` reports web-process liveness only; use `/status` to inspect scanner readiness. No Telegram webhook or polling is used.

## Tests

```bash
pytest -q
python -m compileall -q .
```
