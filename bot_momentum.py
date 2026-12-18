"""
bot_momentum.py — Independent entry point for Delta Momentum Hunter.

Adapted from Bot A — Early Momentum, Ignition & Breakout Hunter
for Delta Exchange India REST + WebSocket API.

Usage:
    python bot_a.py

    Or deploy as Render free web service with:
    - GET /ping — returns HTTP 200, empty body
    - POST /run — trigger one cycle of evaluation (for cron-style triggering)
"""

import sys
import os
import signal
import logging
import math
import argparse
import atexit
import hmac
import threading
from pathlib import Path

# Add the project root to the path so we can import sibling modules
sys.path.insert(0, str(Path(__file__).parent))

from data_feed import DataFeed
from indicators import IndicatorSuite
from engines import EngineSuite
from orchestrator import Orchestrator
from state_store import StateStore
from telegram_alerts import TelegramAlerts
from config import get_config, validate_security_config

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("momentum_hunter.log") if os.environ.get("BOT_A_LOGGING") else logging.NullHandler(),
    ],
)
logger = logging.getLogger("momentum")

# Global instances (initialized at startup)
data_feed = None
indicators = None
engines = None
orchestrator = None
state_store = None
telegram = None
config = None
_WORKER_HEALTH = {"state": "starting", "last_cycle_at": None, "last_error": None}
_CYCLE_LOCK = threading.Lock()
_WORKER_START_LOCK = threading.Lock()
_WORKER_STOP = threading.Event()
_WORKER_THREAD = None

# Hybrid universe: retain 60 liquid core markets and rotate 20 momentum leaders.
_UNIVERSE_CACHE = {"refreshed_at": 0, "core": [], "dynamic": [], "catalog_count": 0}
_UNIVERSE_REFRESH_SECONDS = 300


def _momentum_fraction(ticker, product):
    """Return a positive 24h movement fraction from public ticker fields."""
    sources = (ticker or {}, product or {})
    for source in sources:
        # Delta ticker API exposes rolling 24h percentage as
        # ltp_change_24h (e.g. 0.7061 means 0.7061%, not 70.61%).
        try:
            value = abs(float(source.get("ltp_change_24h")))
            if math.isfinite(value):
                return value / 100.0
        except (TypeError, ValueError):
            pass
        for field in ("price_change_24h", "change_24h", "percentage_change_24h",
                      "price_change_percent", "change_percent"):
            try:
                value = abs(float(source.get(field)))
                if value > 0:
                    return value / 100.0 if value > 1.0 else value
            except (TypeError, ValueError):
                pass
        try:
            open_price = float(source.get("open") or 0)
            close_price = float(source.get("close") or 0)
            if open_price > 0 and close_price > 0:
                return abs(close_price - open_price) / open_price
        except (TypeError, ValueError):
            pass
        try:
            open_price = float(source.get("open") or 0)
            high = float(source.get("high") or 0)
            low = float(source.get("low") or 0)
            if open_price > 0 and high >= low > 0:
                return (high - low) / open_price
        except (TypeError, ValueError):
            pass
    return 0.0


def _rank_dynamic_symbols(products, ticker_by_symbol, excluded_symbols,
                          activity_score, limit):
    """Rank non-core live perpetuals by 24h momentum and USD liquidity."""
    if limit <= 0:
        return []
    rows = []
    excluded = set(excluded_symbols)
    seen = set()
    for product in products:
        symbol = str(product.get("symbol", "")).strip().upper()
        if not symbol or symbol in excluded or symbol in seen:
            continue
        seen.add(symbol)
        ticker = ticker_by_symbol.get(symbol, {})
        try:
            liquidity = float(activity_score(product))
        except (TypeError, ValueError):
            liquidity = 0.0
        momentum = _momentum_fraction(ticker, product)
        if not math.isfinite(liquidity) or liquidity <= 0:
            continue
        if not math.isfinite(momentum) or momentum < 0:
            continue
        rows.append((symbol, momentum, liquidity))

    if not rows:
        return []

    # Percentile ranks avoid mixing incomparable raw units (price return vs USD
    # turnover). Momentum receives 65% of the score, liquidity 35%.
    momentum_order = {
        row[0]: rank for rank, row in enumerate(
            sorted(rows, key=lambda item: (item[1], item[2], item[0]))
        )
    }
    liquidity_order = {
        row[0]: rank for rank, row in enumerate(
            sorted(rows, key=lambda item: (item[2], item[1], item[0]))
        )
    }
    denominator = max(1, len(rows) - 1)

    def combined(row):
        symbol = row[0]
        momentum_rank = momentum_order[symbol] / denominator
        liquidity_rank = liquidity_order[symbol] / denominator
        return 0.65 * momentum_rank + 0.35 * liquidity_rank

    ranked = sorted(
        rows,
        key=lambda row: (combined(row), row[1], row[2], row[0]),
        reverse=True,
    )
    return [row[0] for row in ranked[:limit]]


def handle_sigterm(signum, frame):
    """Handle SIGTERM/SIGINT for graceful shutdown."""
    logger.info("Received shutdown signal. Performing graceful shutdown...")
    if state_store:
        state_store.save_state()
    logger.info("State saved. Exiting.")
    sys.exit(0)


def initialize():
    """Initialize all components."""
    global data_feed, indicators, engines, orchestrator, state_store, telegram, config

    config = get_config()
    # Refuse to start if signed feedback could be forged with a known/default key.
    validate_security_config(config)

    # Initialize data feed (Delta India REST + WebSocket)
    data_feed = DataFeed(config)
    logger.info("Data feed initialized")

    # Initialize indicators
    indicators = IndicatorSuite(config)
    logger.info("Indicator suite initialized")

    # Initialize engine suite (8 engines A1–A8)
    engines = EngineSuite(config)
    logger.info("Engine suite initialized (%d engines)", len(engines.engines))

    # Initialize orchestrator
    orchestrator = Orchestrator(config, engines, indicators)
    logger.info("Orchestrator initialized")

    # Initialize state store (SQLite for local state + Neon Postgres for persistent)
    state_store = StateStore(config)
    logger.info("State store initialized")

    # Initialize Telegram alerts
    telegram = TelegramAlerts(config)
    logger.info("Telegram alerts initialized")

    logger.info("All components initialized successfully")


def _run_cycle_once():
    """Fetch completed candles and evaluate the configured symbol universe."""
    global data_feed, indicators, engines, orchestrator, state_store, telegram, config
    _WORKER_HEALTH.update({"state": "scanning", "last_error": None})

    async def fetch_histories():
        import asyncio
        from datetime import datetime, timezone
        semaphore = asyncio.Semaphore(8)
        interval = 300 if config.PRIMARY_TIMEFRAME == "5m" else 60
        end_time = (int(datetime.now(timezone.utc).timestamp()) // interval) * interval - interval
        # Delta history supports up to 2,000 candles; retain enough context for
        # prior-day and rolling prior-week level calculations.
        history_limit = 2000
        start_time = end_time - history_limit * interval

        async def fetch_one(symbol):
            async with semaphore:
                try:
                    candles = await data_feed.fetch_candle_history(
                        symbol, config.PRIMARY_TIMEFRAME, start_time, end_time
                    )
                    return symbol, candles
                except Exception:
                    logger.exception("Candle fetch failed for %s", symbol)
                    return symbol, []

        configured_symbols = list(dict.fromkeys(
            str(symbol).strip().upper()
            for symbol in config.DEFAULT_SYMBOLS[:config.MAX_SYMBOLS]
            if str(symbol).strip()
        ))
        import time
        now = time.time()
        products = None
        cache_fresh = (
            _UNIVERSE_CACHE["core"]
            and now - _UNIVERSE_CACHE["refreshed_at"] < _UNIVERSE_REFRESH_SECONDS
        )
        if cache_fresh:
            candidate_target = len(_UNIVERSE_CACHE["core"]) + len(_UNIVERSE_CACHE["dynamic"])
            symbols = (_UNIVERSE_CACHE["core"] + _UNIVERSE_CACHE["dynamic"])[:candidate_target]
            logger.info(
                "Using cached hybrid universe: core=%d dynamic=%d candidates=%d target_active=%d",
                len(_UNIVERSE_CACHE["core"]), len(_UNIVERSE_CACHE["dynamic"]), len(symbols), config.MAX_SYMBOLS,
            )
        else:
            products = await data_feed.fetch_products()
            tickers = await data_feed.fetch_tickers() if products else []
            ticker_by_symbol = {
                str(ticker.get("symbol", "")).strip().upper(): ticker
                for ticker in tickers
            }
            if products:
                live_products = [
                    product for product in products
                    if isinstance(product, dict) and product.get("symbol")
                ]
                live_by_symbol = {
                    str(product.get("symbol", "")).strip().upper(): product
                    for product in live_products
                }
                configured_live = [
                    symbol for symbol in configured_symbols
                    if symbol in live_by_symbol
                ]
                unavailable = [
                    symbol for symbol in configured_symbols
                    if symbol not in live_by_symbol
                ]

                def activity_score(product):
                    # Delta's current ticker schema exposes 24h USD turnover as
                    # turnover_usd. Prefer it over contract volume or raw turnover.
                    symbol = str(product.get("symbol", "")).strip().upper()
                    ticker = ticker_by_symbol.get(symbol, {})
                    for field in ("turnover_usd", "turnover", "turnover_24h",
                                  "quote_volume", "volume_24h", "volume", "daily_volume"):
                        try:
                            value = float(ticker.get(field) or 0)
                            if value > 0:
                                return value
                        except (TypeError, ValueError):
                            continue
                    # Product metadata is only a last-resort ranking signal.
                    for field in ("turnover_usd", "turnover", "volume_24h", "volume"):
                        try:
                            value = float(product.get(field) or 0)
                            if value > 0:
                                return value
                        except (TypeError, ValueError):
                            continue
                    return 0.0

                configured_set = set(configured_live)
                ranked = sorted(
                    live_products,
                    key=lambda product: (
                        activity_score(product),
                        str(product.get("symbol", "")).strip().upper() in configured_set,
                    ),
                    reverse=True,
                )
                ranked_symbols = [
                    str(product.get("symbol", "")).strip().upper()
                    for product in ranked
                    if str(product.get("symbol", "")).strip()
                ]

                # Preserve the existing core between refreshes. On first boot,
                # seed it from the most liquid live perpetuals; only replace
                # contracts that have left the live catalogue.
                core_target = min(60, config.MAX_SYMBOLS)
                dynamic_target = min(
                    int(getattr(config, "DYNAMIC_SYMBOLS", 20)),
                    max(0, config.MAX_SYMBOLS - core_target),
                )
                retained_core = [
                    symbol for symbol in _UNIVERSE_CACHE["core"]
                    if symbol in live_by_symbol
                ][:core_target]
                core = list(retained_core)
                core_set = set(core)
                for symbol in ranked_symbols:
                    if len(core) >= core_target:
                        break
                    if symbol not in core_set:
                        core.append(symbol)
                        core_set.add(symbol)

                dynamic = _rank_dynamic_symbols(
                    live_products, ticker_by_symbol, core_set,
                    activity_score, dynamic_target,
                )
                candidate_target = len(core) + len(dynamic)
                _UNIVERSE_CACHE.update({
                    "refreshed_at": now,
                    "core": core,
                    "dynamic": dynamic,
                    "catalog_count": len(live_by_symbol),
                })
                symbols = core + dynamic
                ticker_coverage = sum(
                    1 for product in live_products
                    if activity_score(product) > 0
                )
                logger.info(
                    "Hybrid Delta universe refreshed: core=%d dynamic_momentum=%d "
                    "selected=%d target=%d catalog_live=%d configured_live=%d "
                    "ticker_turnover_coverage=%d top_core=%s top_dynamic=%s unavailable=%s",
                    len(core), len(dynamic), len(symbols), config.MAX_SYMBOLS,
                    len(live_by_symbol), len(configured_live), ticker_coverage,
                    ",".join(core[:8]),
                    ",".join(dynamic[:8]),
                    ",".join(unavailable) or "none",
                )
            elif _UNIVERSE_CACHE["core"]:
                symbols = (_UNIVERSE_CACHE["core"] + _UNIVERSE_CACHE["dynamic"])
                logger.warning("Delta discovery failed; retaining last known hybrid universe (%d symbols)", len(symbols))
            else:
                logger.warning(
                    "Delta product discovery unavailable; using %d configured symbols "
                    "as temporary fallback (target=%d)",
                    len(configured_symbols), config.MAX_SYMBOLS,
                )
                symbols = configured_symbols[:config.MAX_SYMBOLS]

        if not symbols:
            logger.error("Delta returned no usable symbols; skipping scan")
            await data_feed.close()
            return []
        if len(symbols) < config.MAX_SYMBOLS:
            logger.warning(
                "Live perpetual catalog has only %d candidates; active scan target is %d",
                len(symbols), config.MAX_SYMBOLS,
            )

        # Keep unresolved signal symbols in the scan so universe rotation cannot
        # silently stop their SL/TP monitoring.
        try:
            open_risk_symbols = state_store.get_open_risk_symbols()
        except Exception:
            logger.exception("Could not load open risk symbols for scan priority")
            open_risk_symbols = []
        if open_risk_symbols:
            symbols = list(dict.fromkeys(open_risk_symbols + symbols))
            logger.info("Prioritizing %d symbols with unresolved SL/TP plans", len(open_risk_symbols))
        candidate_histories = await asyncio.gather(*(fetch_one(symbol) for symbol in symbols))
        # Select active markets before fetching daily baselines, all on this same
        # event loop so the shared aiohttp session is never reused across loops.
        active_histories = []
        candidate_flat_count = 0
        candidate_flat_traded_count = 0
        candidate_stale_count = 0
        flat_candidate_diagnostics = []
        for symbol, history in candidate_histories:
            history.sort(key=lambda item: item.timestamp)
            if not history or len(history) < indicators.min_warmup:
                continue
            latest = history[-1]
            if not latest.is_fresh or not IndicatorSuite.validate_candle(latest):
                candidate_stale_count += 1
                continue
            if latest.range <= 0 and latest.volume <= 0:
                candidate_flat_count += 1
                if len(flat_candidate_diagnostics) < 20:
                    trailing_flat = 0
                    for prior in reversed(history):
                        if prior.range > 0:
                            break
                        trailing_flat += 1
                    flat_candidate_diagnostics.append(
                        f"{symbol}(vol={latest.volume:g},flat_run={trailing_flat})"
                    )
                continue
            if latest.range <= 0:
                # Flat-price candles with real traded volume are still live prints;
                # let the existing engines inspect them rather than discarding them.
                candidate_flat_traded_count += 1
            active_histories.append((symbol, history))
            if len(active_histories) >= config.MAX_SYMBOLS:
                break

        daily_histories = await fetch_daily_histories(
            [symbol for symbol, _ in active_histories]
        )
        daily_lengths = [len(rows) for rows in daily_histories.values()]
        daily_complete = sum(
            1 for count in daily_lengths if count >= int(config.A8_COMPARE_LAST)
        )
        logger.info(
            "Daily baseline coverage: symbols=%d complete_%dd=%d min_bars=%d max_bars=%d",
            len(daily_lengths), int(config.A8_COMPARE_LAST), daily_complete,
            min(daily_lengths) if daily_lengths else 0,
            max(daily_lengths) if daily_lengths else 0,
        )
        await data_feed.close()
        return (active_histories, daily_histories, len(candidate_histories),
                candidate_flat_count, candidate_flat_traded_count,
                candidate_stale_count, flat_candidate_diagnostics)

    async def fetch_daily_histories(active_symbols):
        import asyncio
        from datetime import datetime, timezone
        semaphore = asyncio.Semaphore(8)
        current_day_start = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        daily_end = int(current_day_start.timestamp()) - 1
        daily_start = daily_end - (int(config.A8_COMPARE_LAST) + 5) * 86400

        async def fetch_daily(symbol):
            async with semaphore:
                try:
                    return symbol, await data_feed.fetch_candle_history(
                        symbol, "1d", daily_start, daily_end
                    )
                except Exception:
                    logger.exception("Daily history fetch failed for %s", symbol)
                    return symbol, []

        return dict(await asyncio.gather(*(fetch_daily(symbol) for symbol in active_symbols)))

    try:
        import asyncio
        (histories, daily_histories, candidate_count, candidate_flat_count,
         candidate_flat_traded_count, candidate_stale_count,
         flat_candidate_diagnostics) = asyncio.run(fetch_histories())
        logger.info(
            "Active universe filter: candidates=%d active_selected=%d target=%d "
            "flat_no_volume=%d flat_with_volume=%d stale_or_invalid=%d",
            candidate_count, len(histories), config.MAX_SYMBOLS,
            candidate_flat_count, candidate_flat_traded_count, candidate_stale_count,
        )
        if flat_candidate_diagnostics:
            logger.info("Flat candidate samples: %s", ";".join(flat_candidate_diagnostics))
        outcome_histories = {symbol: history for symbol, history in histories}
        updated_risk = state_store.update_risk_tracker_batch(outcome_histories)
        if updated_risk:
            logger.info("SL/TP tracker updated: %d signal records", updated_risk)
        updated_outcomes = state_store.update_signal_outcomes_batch(outcome_histories)
        if updated_outcomes:
            logger.info("Objective signal outcomes updated: %d", updated_outcomes)
        evaluated = 0
        empty_history = 0
        insufficient_history = 0
        stale_or_invalid = 0
        no_movement = candidate_flat_count
        flat_candle_diagnostics = []
        for symbol, history in histories:
            history.sort(key=lambda item: item.timestamp)
            daily_history = daily_histories.get(symbol, [])
            daily_history.sort(key=lambda item: item.timestamp)
            if not history:
                empty_history += 1
                logger.warning("Skipping %s: API returned zero candles", symbol)
                continue
            if len(history) < indicators.min_warmup:
                insufficient_history += 1
                logger.warning(
                    "Skipping %s: warm-up %d/%d candles",
                    symbol, len(history), indicators.min_warmup,
                )
                continue
            candle = history[-1]
            candle_fresh = candle.is_fresh
            candle_valid = IndicatorSuite.validate_candle(candle)
            if not candle_fresh or not candle_valid:
                stale_or_invalid += 1
                logger.warning(
                    "Skipping %s: latest candle rejected (fresh=%s age=%ss valid=%s "
                    "open=%s high=%s low=%s close=%s volume=%s timestamp=%s)",
                    symbol, candle_fresh, candle.age_seconds, candle_valid,
                    candle.open, candle.high, candle.low, candle.close,
                    candle.volume, candle.timestamp,
                )
                continue
            if candle.range <= 0 and candle.volume <= 0:
                no_movement += 1
                trailing_flat = 0
                last_moving_candle = None
                for prior in reversed(history):
                    if prior.high > prior.low:
                        last_moving_candle = prior
                        break
                    trailing_flat += 1
                inactive_minutes = (
                    round((candle.timestamp - last_moving_candle.timestamp) / 60, 1)
                    if last_moving_candle else None
                )
                flat_candle_diagnostics.append(
                    f"{symbol}(vol={candle.volume:g},price={candle.close:g},"
                    f"flat_run={trailing_flat},last_move_min_ago={inactive_minutes})"
                )
                continue
            indicator_values = indicators.compute_all(symbol, candle, history)
            previous_indicator_values = None
            if len(history) >= indicators.min_warmup + 1:
                previous_candle = history[-2]
                previous_indicator_values = indicators.compute_all(
                    symbol, previous_candle, history[:-1]
                )
            ctx = {
                "candle": candle, "history": history, "indicators": indicator_values,
                "timestamp": candle.timestamp, "symbol": symbol,
                "direction": None, "previous_indicators": previous_indicator_values,
                "daily_history": daily_history,
            }
            results = engines.evaluate_all(symbol, ctx)
            aggregate = orchestrator.aggregate(results, ctx)
            for signal_item in aggregate.signals:
                # One event per symbol/direction/completed candle, independent of engine attribution.
                event_key = state_store.claim_notification(signal_item, config.PRIMARY_TIMEFRAME)
                if event_key is None:
                    logger.info("Duplicate notification suppressed: %s %s candle=%s",
                                signal_item.symbol, signal_item.direction, signal_item.candle_time)
                    continue
                try:
                    state_store.save_signal(signal_item)
                except Exception:
                    logger.exception("Signal persistence failed")
                try:
                    delivered = telegram.send(signal_item)
                    if delivered:
                        state_store.set_notification_status(event_key, "delivered")
                    else:
                        state_store.set_notification_status(event_key, "retry")
                        if not state_store.notification_is_neon_backed(event_key):
                            state_store.queue_unsent(signal_item, event_key=event_key)
                except Exception:
                    logger.exception("Telegram delivery failed; queueing signal")
                    state_store.set_notification_status(event_key, "retry")
                    if not state_store.notification_is_neon_backed(event_key):
                        state_store.queue_unsent(signal_item, event_key=event_key)
            evaluated += 1
        logger.info(
            "Cycle complete: evaluated=%d/%d active_selected=%d candidates=%d empty=%d "
            "insufficient_warmup=%d stale_or_invalid=%d flat_no_volume=%d flat_with_volume=%d",
            evaluated, config.MAX_SYMBOLS, len(histories), candidate_count,
            empty_history, insufficient_history, stale_or_invalid,
            no_movement, candidate_flat_traded_count,
        )
        if flat_candle_diagnostics:
            logger.info(
                "Flat-candidate diagnostics (%d): %s",
                len(flat_candidate_diagnostics), ";".join(flat_candidate_diagnostics),
            )
        # Durable Neon outbox survives Render restarts; local queue is a fast fallback.
        state_store.process_unsent_queue(telegram)
        state_store.process_notification_retries(telegram)
        state_store.process_pending_saves()
        state_store.save_state()
    except Exception as exc:
        _WORKER_HEALTH.update({"state": "error", "last_error": str(exc)})
        logger.exception("Evaluation cycle failed")
    finally:
        _WORKER_HEALTH["last_cycle_at"] = __import__("time").time()
        if _WORKER_HEALTH.get("state") == "scanning":
            _WORKER_HEALTH.update({"state": "running", "last_error": None})
        try:
            import asyncio
            asyncio.run(data_feed.close())
        except Exception:
            logger.debug("Data feed cleanup skipped", exc_info=True)


def run_cycle():
    """Run at most one scan at a time across HTTP and background triggers."""
    if not _CYCLE_LOCK.acquire(blocking=False):
        logger.warning("Scan request skipped: an evaluation cycle is already running")
        return False
    try:
        _run_cycle_once()
        return True
    finally:
        _CYCLE_LOCK.release()


def main():
    """Main entry point.

    Default execution starts Gunicorn so the existing Render command
    `python bot_momentum.py` remains deployable while using a real WSGI server.
    """
    parser = argparse.ArgumentParser(
        description="Delta Momentum Hunter — Telegram signal bot"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single evaluation cycle and exit (useful for cron/Scheduler)",
    )
    parser.add_argument(
        "--web",
        action="store_true",
        help="Run the Flask development server locally (Render uses Gunicorn)",
    )
    args = parser.parse_args()

    if args.web:
        install_signal_handlers()
        run_web_mode()
        return

    if args.once:
        install_signal_handlers()
        initialize()
        run_cycle()
        return

    # Keep the legacy Render start command working, but execute the production
    # WSGI server. Gunicorn owns process signals; do not override its handlers.
    from gunicorn.app.wsgiapp import run as gunicorn_run
    sys.argv = [
        "gunicorn",
        "--workers", "1",
        "--threads", "4",
        "--bind", f"0.0.0.0:{os.environ.get('PORT', '8080')}",
        "--timeout", "120",
        "--graceful-timeout", "30",
        "--access-logfile", "-",
        "--error-logfile", "-",
        "wsgi:app",
    ]
    logger.info("Launching Gunicorn WSGI server; Telegram scanner starts in its worker")
    gunicorn_run()

def install_signal_handlers():
    """Register process signal handlers from the main interpreter thread."""
    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)


def create_app():
    """Create the small WSGI health/feedback app served by Gunicorn."""
    from flask import Flask, jsonify, request

    app = Flask(__name__)

    @app.route("/", methods=["GET", "HEAD"])
    def index():
        return jsonify({"status": "ok", "service": "Delta Momentum Hunter"}), 200

    @app.route("/health", methods=["GET", "HEAD"])
    def health():
        """Lightweight process-liveness endpoint used by Render health checks."""
        return jsonify({"status": "ok", "service": "Delta Momentum Hunter"}), 200

    @app.route("/ping", methods=["GET", "HEAD"])
    def ping():
        """Keepalive endpoint retained for external cron monitoring."""
        return "", 200

    @app.route("/status", methods=["GET"])
    def status():
        """Worker readiness and last-cycle diagnostics."""
        import time
        last_cycle = _WORKER_HEALTH.get("last_cycle_at")
        age = int(time.time() - last_cycle) if last_cycle else None
        database = state_store.health_check() if state_store else {
            "status": "initializing", "ok": False
        }
        worker_healthy = (
            _WORKER_HEALTH.get("state") == "running"
            and age is not None
            and age <= max(900, config.EVAL_INTERVAL * 3 if config else 900)
        )
        healthy = worker_healthy and database.get("ok", False)
        return jsonify({
            "service": "Delta Momentum Hunter",
            "status": "ready" if healthy else "degraded",
            "worker": _WORKER_HEALTH.get("state"),
            "last_cycle_age_seconds": age,
            "last_error": _WORKER_HEALTH.get("last_error"),
            "database": database,
            "engine_names": [
                type(engine).__name__.replace("Engine", "")
                for engine in engines.engines
            ] if engines else [],
            "timeframe": config.PRIMARY_TIMEFRAME if config else "5m",
        }), 200 if healthy else 503

    @app.route("/run", methods=["POST"])
    def run_manual():
        """Trigger a scan only for callers with the separate run bearer secret."""
        expected = os.environ.get("RUN_SECRET_KEY", "").strip()
        if not expected:
            # Manual triggering is disabled unless an operator explicitly enables it.
            return jsonify({"status": "disabled"}), 404
        supplied = request.headers.get("Authorization", "")
        expected_header = f"Bearer {expected}"
        if not hmac.compare_digest(supplied, expected_header):
            return jsonify({"status": "unauthorized"}), 401
        if not run_cycle():
            return jsonify({"status": "busy", "message": "A scan is already running"}), 409
        return jsonify({"status": "cycle complete"}), 200

    @app.route("/fb", methods=["GET", "POST"])
    def feedback():
        """GET is preview-safe; only explicit POST records a signed vote."""
        import time
        values = request.args if request.method == "GET" else request.form
        sid = values.get("sid", "")
        vote = values.get("v", "")
        raw_ts = values.get("ts", "")
        signature = values.get("sig", "")
        allowed = {"good_entry", "too_early", "too_late", "bad_signal"}
        try:
            timestamp = int(raw_ts)
        except (TypeError, ValueError):
            return "Invalid feedback link", 400
        if not sid or vote not in allowed or abs(int(time.time()) - timestamp) > 7 * 24 * 3600:
            return "Invalid or expired feedback link", 400
        payload = {"sid": sid, "v": vote, "ts": timestamp}
        if not telegram or not telegram._verify_signature(payload, signature):
            return "Invalid feedback signature", 400
        if request.method == "GET":
            from flask import render_template_string
            page = render_template_string(
                """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
                <title>Confirm feedback</title></head><body style="font-family:system-ui;max-width:420px;margin:48px auto;padding:20px;text-align:center">
                <h3>Confirm signal feedback</h3><p>Record <b>{{ vote_label }}</b> for <code>{{ sid }}</code>?</p>
                <form method="post" action="/fb">
                <input type="hidden" name="sid" value="{{ sid }}"><input type="hidden" name="v" value="{{ vote }}">
                <input type="hidden" name="ts" value="{{ timestamp }}"><input type="hidden" name="sig" value="{{ signature }}">
                <button type="submit">Confirm feedback</button></form></body></html>""",
                sid=sid, vote=vote, vote_label=vote.replace("_", " "),
                timestamp=timestamp, signature=signature,
            )
            response = app.make_response(page)
            response.headers["Cache-Control"] = "no-store"
            response.headers["X-Robots-Tag"] = "noindex, nofollow"
            return response, 200
        try:
            if not state_store:
                return "Feedback storage unavailable", 503
            state_store.save_feedback(sid, vote)
            return "<h3>Feedback saved</h3>", 200
        except Exception:
            logger.exception("Feedback persistence failed")
            return "Could not save feedback", 503

    @app.route("/stats", methods=["GET"])
    def stats():
        """Protected daily training/outcome report."""
        key = request.args.get("key", "")
        expected = os.environ.get("STATS_SECRET_KEY", "")
        if not expected or not hmac.compare_digest(key, expected):
            return "Unauthorized", 401
        if not state_store:
            return jsonify({"status": "starting"}), 503
        return jsonify(state_store.get_stats()), 200

    return app


def _background_worker_loop():
    """Initialize and run scans on a fixed start-to-start interval."""
    import time
    while not _WORKER_STOP.is_set():
        cycle_started = time.monotonic()
        try:
            if config is None or state_store is None or engines is None:
                _WORKER_HEALTH.update({"state": "initializing", "last_error": None})
                initialize()
                logger.info("Gunicorn-managed Telegram signal worker initialized")
            interval = config.EVAL_INTERVAL if config else 300
            logger.info(
                "Scanner schedule configured: interval_seconds=%d max_symbols=%d",
                interval, config.MAX_SYMBOLS if config else 0,
            )
            run_cycle()
            # Keep cycle starts five minutes apart; don't add the scan duration
            # on top of the configured interval.
            remaining = max(0.0, interval - (time.monotonic() - cycle_started))
            _WORKER_STOP.wait(remaining)
        except Exception as exc:
            _WORKER_HEALTH.update({"state": "error", "last_error": str(exc)})
            logger.exception("Signal worker failed; retrying in 30 seconds")
            _WORKER_STOP.wait(30)


def shutdown_background_worker():
    """Best-effort graceful shutdown for Gunicorn worker recycling."""
    _WORKER_STOP.set()
    worker = _WORKER_THREAD
    if worker and worker.is_alive() and worker is not threading.current_thread():
        worker.join(timeout=20)
    if state_store:
        try:
            state_store.save_state()
            logger.info("State saved during Gunicorn shutdown")
        except Exception:
            logger.exception("Could not save state during Gunicorn shutdown")


def start_background_worker():
    """Start exactly one scanner thread inside the single Gunicorn worker."""
    global _WORKER_THREAD
    with _WORKER_START_LOCK:
        if _WORKER_THREAD and _WORKER_THREAD.is_alive():
            return _WORKER_THREAD
        _WORKER_STOP.clear()
        _WORKER_THREAD = threading.Thread(
            target=_background_worker_loop,
            name="signal-worker",
            daemon=True,
        )
        _WORKER_THREAD.start()
        atexit.register(shutdown_background_worker)
        logger.info("Background Telegram scanner thread started")
        return _WORKER_THREAD


def run_web_mode():
    """Compatibility entry point for local Flask mode; Render uses Gunicorn."""
    start_background_worker()
    app = create_app()
    port = int(os.environ.get("PORT", 8080))
    logger.info("Starting development WSGI server on 0.0.0.0:%s", port)
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
