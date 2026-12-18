"""
state_store.py — SQLite local state + Neon Postgres persistent storage.

Handles:
- Event IDs and deduplication (same symbol + engine + direction + candle time)
- Alert history and restart recovery (unsent queue)
- Signal storage in Neon Postgres (batch writes, let the database sleep)
- Restart resilience: recover candles, open signals, and unsent queue
"""

import sqlite3
import os
import tempfile
import psycopg2
from psycopg2.extras import execute_values
import logging
import json
import time
import hashlib
from typing import Any, List, Optional, Tuple, Dict
from datetime import datetime, timezone
from contextlib import closing

logger = logging.getLogger("bot_a.state_store")


class StateStore:
    """Persistent state management for the bot."""

    def __init__(self, config: Any):
        self.config = config
        self.sqlite_path = config.SQLITE_PATH
        if self.sqlite_path == ":memory:":
            fd, self.sqlite_path = tempfile.mkstemp(prefix="delta_state_", suffix=".sqlite")
            os.close(fd)
        self.neon_url = config.NEON_DB_URL
        self.neon_initialized = False

        # Initialize SQLite for local/ephemeral state
        self._init_sqlite()
        # Initialize Neon schema (if needed)
        self._init_neon()

        # In-memory deduplication cache
        self.dedup_cache: Dict[Tuple, bool] = {}

        # Unsent signal queue (priority queue newest first)
        self.unsent_queue: List[Any] = []
        self._neon_notification_keys = set()

    def _init_sqlite(self):
        """Initialize SQLite local database."""
        try:
            db_dir = os.path.dirname(os.path.abspath(self.sqlite_path))
            os.makedirs(db_dir, exist_ok=True)
            conn = sqlite3.connect(self.sqlite_path)
            cursor = conn.cursor()
            # Table for deduplication
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS signal_dedup (
                    symbol TEXT,
                    engine_name TEXT,
                    direction TEXT,
                    candle_time INTEGER,
                    PRIMARY KEY (symbol, engine_name, direction, candle_time)
                )
            """)
            # Table for alert history / unsent queue
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS unsent_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    signal_json TEXT,
                    created_at INTEGER,
                    attempts INTEGER DEFAULT 0
                )
            """)
            # Local retry queue for signals that could not be persisted to Neon.
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS pending_signal_saves (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    signal_json TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    attempts INTEGER DEFAULT 0
                )
            """)
            # Table for candle state (to survive restarts)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS candle_state (
                    symbol TEXT,
                    timestamp INTEGER,
                    open REAL, high REAL, low REAL, close REAL, volume REAL,
                    PRIMARY KEY (symbol, timestamp)
                )
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS notification_events (
                    event_key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    updated_at INTEGER NOT NULL
                )
            """)
            conn.commit()
            conn.close()
        except Exception as e:
            logger.error("Failed to initialize SQLite: %s", e)

    def _init_neon(self):
        """Initialize Neon Postgres schema; record failure for readiness checks."""
        if not self.neon_url:
            logger.error("Neon Postgres is not configured; durable persistence is unavailable")
            return
        try:
            conn = psycopg2.connect(self.neon_url)
            cursor = conn.cursor()
            # Table for persistent signal storage
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS signals (
                    id SERIAL PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    engine_name TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    candle_time BIGINT NOT NULL,
                    score REAL,
                    threshold REAL,
                    details TEXT,
                    indicators JSONB,
                    feedback TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS idx_signals_symbol ON signals(symbol);
                CREATE INDEX IF NOT EXISTS idx_signals_engine ON signals(engine_name);
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS notification_events (
                    event_key TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    direction TEXT NOT NULL CHECK (direction IN ('LONG','SHORT')),
                    candle_time BIGINT NOT NULL,
                    setup_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'reserved'
                        CHECK (status IN ('reserved','retry','delivered')),
                    score REAL,
                    payload JSONB NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_notification_events_retry
                ON notification_events(status, updated_at)
            """)
            conn.commit()
            conn.close()
            self.neon_initialized = True
            logger.info("Neon Postgres schema initialized successfully")
        except Exception as e:
            self.neon_initialized = False
            logger.exception("Failed to initialize Neon Postgres: %s", e)

    def health_check(self) -> Dict[str, Any]:
        """Verify Neon connectivity and required persistence tables on demand."""
        if not self.neon_url:
            return {"status": "unconfigured", "ok": False}
        try:
            with closing(psycopg2.connect(self.neon_url, connect_timeout=5)) as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        SELECT to_regclass('public.signals'),
                               to_regclass('public.notification_events')
                    """)
                    signals_table, notifications_table = cursor.fetchone()
            if not signals_table or not notifications_table:
                return {
                    "status": "schema_incomplete", "ok": False,
                    "signals_table": bool(signals_table),
                    "notification_events_table": bool(notifications_table),
                }
            self.neon_initialized = True
            return {"status": "connected", "ok": True,
                    "signals_table": True, "notification_events_table": True}
        except Exception as exc:
            self.neon_initialized = False
            logger.warning("Neon health check failed: %s", exc)
            return {"status": "unavailable", "ok": False}

    # --- Deduplication ---

    def is_duplicate(self, key: Tuple) -> bool:
        """Check if a signal has already been processed (same symbol/engine/dir/time)."""
        # Check in-memory cache first
        if key in self.dedup_cache:
            return True

        # Check SQLite
        try:
            conn = sqlite3.connect(self.sqlite_path)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT 1 FROM signal_dedup WHERE symbol=? AND engine_name=? AND direction=? AND candle_time=?",
                key
            )
            exists = cursor.fetchone() is not None
            conn.close()

            if exists:
                self.dedup_cache[key] = True
            return exists
        except Exception as e:
            logger.error("Deduplication check error: %s", e)
            return False

    def mark_processed(self, key: Tuple):
        """Mark a signal as processed in SQLite and cache."""
        try:
            conn = sqlite3.connect(self.sqlite_path)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT OR IGNORE INTO signal_dedup (symbol, engine_name, direction, candle_time) VALUES (?, ?, ?, ?)",
                key
            )
            conn.commit()
            conn.close()
            self.dedup_cache[key] = True
        except Exception as e:
            logger.error("Deduplication mark error: %s", e)


    # --- Durable notification idempotency and delivery state ---

    @staticmethod
    def notification_identity(signal: Any, timeframe: str = "5m") -> Tuple[str, str]:
        """Identity is one direction per symbol/timeframe/completed candle, not per engine."""
        identity = "|".join((str(signal.symbol).upper(), str(timeframe).lower(),
                             str(signal.direction).upper(), str(int(signal.candle_time))))
        event_key = hashlib.sha256(identity.encode("utf-8")).hexdigest()
        fingerprint_source = "|".join((str(signal.symbol).upper(), str(timeframe).lower(),
            str(signal.direction).upper(), str(signal.engine_name), str(signal.details).strip()))
        fingerprint = hashlib.sha256(fingerprint_source.encode("utf-8")).hexdigest()
        return event_key, fingerprint

    def claim_notification(self, signal: Any, timeframe: str = "5m") -> Optional[str]:
        """Atomically reserve a notification; return None for an already-seen candle event."""
        event_key, fingerprint = self.notification_identity(signal, timeframe)
        payload = {"symbol": signal.symbol, "engine_name": signal.engine_name,
            "direction": signal.direction, "candle_time": int(signal.candle_time),
            "score": float(signal.score), "threshold": float(signal.threshold),
            "details": str(signal.details), "timeframe": timeframe, "event_key": event_key,
            "indicators_ctx": getattr(signal, "indicators_ctx", {}) or {}}
        encoded = json.dumps(payload, default=str)
        if self.neon_url:
            try:
                with closing(psycopg2.connect(self.neon_url)) as conn:
                    with conn:
                        with conn.cursor() as cursor:
                            cursor.execute(
                                """INSERT INTO notification_events
                                   (event_key,symbol,timeframe,direction,candle_time,
                                    setup_fingerprint,status,score,payload)
                                   SELECT %s,%s,%s,%s,%s,%s,'reserved',%s,%s
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM notification_events prior
                                       WHERE prior.setup_fingerprint=%s
                                         AND prior.status='delivered'
                                         AND prior.candle_time < %s
                                         AND prior.candle_time >= %s
                                         AND COALESCE(prior.score,0) >= %s
                                   )
                                   ON CONFLICT (event_key) DO UPDATE
                                   SET status='reserved', score=EXCLUDED.score,
                                       payload=EXCLUDED.payload, updated_at=CURRENT_TIMESTAMP
                                   WHERE notification_events.status='retry'
                                      OR (notification_events.status='reserved'
                                          AND notification_events.updated_at < CURRENT_TIMESTAMP - INTERVAL '2 minutes')
                                   RETURNING event_key""",
                                (event_key, signal.symbol, timeframe, signal.direction,
                                 int(signal.candle_time), fingerprint, float(signal.score), encoded,
                                 fingerprint, int(signal.candle_time),
                                 int(signal.candle_time) - 4 * {"1m":60,"3m":180,"5m":300,"15m":900,
                                 "30m":1800,"1h":3600,"2h":7200,"4h":14400}.get(timeframe,300),
                                 float(signal.score)))
                            if cursor.fetchone() is None:
                                return None
                self._neon_notification_keys.add(event_key)
                return event_key
            except Exception as exc:
                logger.error("Neon notification reservation failed; using local fallback: %s", exc)
        try:
            with closing(sqlite3.connect(self.sqlite_path)) as conn:
                cur = conn.execute(
                    "INSERT OR IGNORE INTO notification_events(event_key,status,payload_json,updated_at) VALUES(?,?,?,?)",
                    (event_key, "reserved", encoded, int(time.time())))
                conn.commit()
                return event_key if cur.rowcount == 1 else None
        except Exception:
            logger.exception("Local notification reservation failed")
            return None

    def notification_is_neon_backed(self, event_key: str) -> bool:
        return event_key in self._neon_notification_keys

    def set_notification_status(self, event_key: str, status: str) -> None:
        """Track delivery; a failed send remains retryable, never falsely delivered."""
        if status not in ("reserved", "retry", "delivered"):
            raise ValueError("Invalid notification status")
        if self.neon_url:
            try:
                with closing(psycopg2.connect(self.neon_url)) as conn:
                    with conn:
                        with conn.cursor() as cursor:
                            cursor.execute(
                                """UPDATE notification_events SET status=%s,
                                   attempts=attempts + CASE WHEN %s='retry' THEN 1 ELSE 0 END,
                                   updated_at=CURRENT_TIMESTAMP WHERE event_key=%s""",
                                (status, status, event_key))
                            if cursor.rowcount > 0:
                                return
                # If the reservation fell back to SQLite during a Neon outage,
                # Neon may be reachable again but have no matching event row.
            except Exception as exc:
                logger.error("Neon notification status update failed: %s", exc)
        try:
            with closing(sqlite3.connect(self.sqlite_path)) as conn:
                conn.execute("UPDATE notification_events SET status=?,updated_at=? WHERE event_key=?",
                             (status, int(time.time()), event_key))
        except Exception:
            logger.exception("Local notification status update failed")

    # --- Signal Storage (Neon) ---

    def save_signal(self, signal: Any):
        """Save a signal to Neon; queue locally when Neon is unavailable."""
        try:
            indicators_json = json.dumps(
                getattr(signal, "indicators_ctx", {}) or {}, default=str
            )
            with closing(psycopg2.connect(self.neon_url)) as conn:
                with conn:
                    with conn.cursor() as cursor:
                        cursor.execute(
                            """
                            INSERT INTO signals
                                (symbol, engine_name, direction, candle_time, score,
                                 threshold, details, indicators)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                            """,
                            (
                                signal.symbol, signal.engine_name, signal.direction,
                                signal.candle_time, signal.score, signal.threshold,
                                signal.details, indicators_json,
                            )
                        )
            return True
        except Exception as e:
            logger.error("Neon save error: %s. Signal queued for later save.", e)
            self.queue_unsent_save(signal)
            return False

    def queue_unsent_save(self, signal: Any):
        """Persist a failed Neon write to the local SQLite retry queue."""
        try:
            signal_data = {
                "symbol": signal.symbol,
                "engine_name": signal.engine_name,
                "direction": signal.direction,
                "candle_time": int(signal.candle_time),
                "score": float(signal.score),
                "threshold": float(signal.threshold),
                "details": str(signal.details),
                "indicators": getattr(signal, "indicators_ctx", {}) or {},
            }
            conn = sqlite3.connect(self.sqlite_path)
            try:
                conn.execute(
                    "INSERT INTO pending_signal_saves (signal_json, created_at) VALUES (?, ?)",
                    (json.dumps(signal_data, default=str), int(time.time()))
                )
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.error("Failed to queue Neon signal save locally: %s", e)

    def process_pending_saves(self, limit: int = 50):
        """Retry pending Neon writes without duplicating already-saved signals."""
        if not self.neon_url:
            return
        try:
            local = sqlite3.connect(self.sqlite_path)
            try:
                rows = local.execute(
                    "SELECT id, signal_json FROM pending_signal_saves ORDER BY id LIMIT ?",
                    (int(limit),)
                ).fetchall()
                for row_id, raw in rows:
                    item = json.loads(raw)
                    try:
                        indicators_json = json.dumps(item.get("indicators", {}), default=str)
                        with closing(psycopg2.connect(self.neon_url)) as conn:
                            with conn:
                                with conn.cursor() as cursor:
                                    cursor.execute(
                                        """
                                        INSERT INTO signals
                                            (symbol, engine_name, direction, candle_time, score,
                                             threshold, details, indicators)
                                        SELECT %s, %s, %s, %s, %s, %s, %s, %s
                                        WHERE NOT EXISTS (
                                            SELECT 1 FROM signals
                                            WHERE symbol = %s AND engine_name = %s
                                              AND direction = %s AND candle_time = %s
                                        )
                                        """,
                                        (
                                            item["symbol"], item["engine_name"], item["direction"],
                                            item["candle_time"], item["score"], item["threshold"],
                                            item["details"], indicators_json,
                                            item["symbol"], item["engine_name"], item["direction"],
                                            item["candle_time"],
                                        )
                                    )
                        local.execute("DELETE FROM pending_signal_saves WHERE id = ?", (row_id,))
                        local.commit()
                    except Exception as e:
                        local.execute(
                            "UPDATE pending_signal_saves SET attempts = attempts + 1 WHERE id = ?",
                            (row_id,)
                        )
                        local.commit()
                        logger.warning("Neon retry failed for queued signal %s: %s", row_id, e)
                        break
            finally:
                local.close()
        except Exception as e:
            logger.error("Failed to process pending Neon saves: %s", e)


    def process_notification_retries(self, telegram_client: Any, limit: int = 50) -> None:
        """Retry durable Neon outbox events after process/container restarts."""
        if not self.neon_url:
            return
        try:
            # Reserve retry rows atomically so overlapping Render instances
            # cannot send the same queued Telegram alert concurrently.
            with closing(psycopg2.connect(self.neon_url)) as conn:
                with conn:
                    with conn.cursor() as cursor:
                        cursor.execute(
                            """WITH retry_batch AS (
                                   SELECT event_key FROM notification_events
                                   WHERE status='retry'
                                   ORDER BY updated_at ASC
                                   FOR UPDATE SKIP LOCKED
                                   LIMIT %s
                               )
                               UPDATE notification_events AS event
                               SET status='reserved', updated_at=CURRENT_TIMESTAMP
                               FROM retry_batch
                               WHERE event.event_key=retry_batch.event_key
                               RETURNING event.event_key, event.payload""",
                            (int(limit),))
                        rows = cursor.fetchall()
            for event_key, payload in rows:
                try:
                    signal_data = payload if isinstance(payload, dict) else json.loads(payload)
                    signal_data["is_late"] = True
                    if telegram_client.send_raw(signal_data):
                        self.set_notification_status(event_key, "delivered")
                    else:
                        self.set_notification_status(event_key, "retry")
                        break
                except Exception as exc:
                    logger.warning("Durable Telegram retry failed for %s: %s", event_key, exc)
                    self.set_notification_status(event_key, "retry")
                    break
        except Exception as exc:
            logger.error("Could not read durable notification retries: %s", exc)

    # --- Unsent Alert Queue (Telegram) ---

    def queue_unsent(self, signal: Any, event_key: Optional[str] = None):
        """Queue a failed Telegram alert in SQLite for later retry."""
        try:
            # Mark late ones with original time (per main requirements)
            signal_data = {
                "symbol": signal.symbol,
                "engine_name": signal.engine_name,
                "direction": signal.direction,
                "candle_time": signal.candle_time,
                "score": signal.score,
                "threshold": signal.threshold,
                "details": signal.details,
                "indicators_ctx": getattr(signal, "indicators_ctx", {}) or {},
                "original_time": int(time.time()),
                "late": True,
                "event_key": event_key,
            }
            conn = sqlite3.connect(self.sqlite_path)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO unsent_queue (signal_json, created_at) VALUES (?, ?)",
                (json.dumps(signal_data, default=str), int(time.time()))
            )
            conn.commit()
            conn.close()
            logger.info("Signal queued in unsent_queue for %s", signal.symbol)
        except Exception as e:
            logger.error("Failed to queue unsent signal: %s", e)

    def process_unsent_queue(self, telegram_client: Any):
        """Retry sending queued alerts, newest first. Never delete until delivered."""
        try:
            conn = sqlite3.connect(self.sqlite_path)
            cursor = conn.cursor()
            # Fetch all unsent, sorted by created_at DESC (newest first)
            cursor.execute("SELECT id, signal_json FROM unsent_queue ORDER BY created_at DESC")
            rows = cursor.fetchall()

            delivered_ids = []
            for row_id, signal_json in rows:
                signal_data = json.loads(signal_json)
                try:
                    # Mark as late if original time was more than 1 minute ago
                    if time.time() - signal_data.get("original_time", 0) > 60:
                        signal_data["is_late"] = True

                    # Attempt send
                    success = telegram_client.send_raw(signal_data)
                    if success:
                        event_key = signal_data.get("event_key")
                        if event_key:
                            self.set_notification_status(event_key, "delivered")
                        delivered_ids.append(row_id)
                    else:
                        # Stop processing queue if we hit rate limits again
                        break
                except Exception as e:
                    logger.warning("Retry send failed for row %d: %s", row_id, e)
                    break

            # Delete only delivered ones
            if delivered_ids:
                cursor.execute(f"DELETE FROM unsent_queue WHERE id IN ({','.join(map(str, delivered_ids))})")
                conn.commit()

            conn.close()
        except Exception as e:
            logger.error("Failed to process unsent queue: %s", e)

    # --- Restart Recovery ---

    def save_state(self):
        """Checkpoint local state to survival restarts."""
        # Most state is already in SQLite (is_duplicate, unsent_queue)
        # Here we could save current candle buffers if needed
        pass

    def recover_state(self) -> Dict[str, Any]:
        """Recover state from SQLite after restart."""
        # Per main requirements: "recover candles, open signals and the unsent queue without resending delivered signals"
        state = {
            "unsent_count": 0,
            "processed_keys": []
        }
        try:
            conn = sqlite3.connect(self.sqlite_path)
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM unsent_queue")
            state["unsent_count"] = cursor.fetchone()[0]

            cursor.execute("SELECT symbol, engine_name, direction, candle_time FROM signal_dedup")
            for row in cursor.fetchall():
                self.dedup_cache[row] = True

            conn.close()
            logger.info("Recovered state: %d unsent signals, %d processed events",
                        state["unsent_count"], len(self.dedup_cache))
        except Exception as e:
            logger.error("Failed to recover state: %s", e)

        return state

    # --- Stats & Feedback ---

    def save_feedback(self, signal_id: str, feedback_type: str):
        """Save feedback against the composite signal key used in Telegram links."""
        try:
            parts = str(signal_id).rsplit("_", 3)
            if len(parts) != 4:
                raise ValueError("Invalid signal reference")
            symbol, engine_name, direction, candle_time = parts
            conn = psycopg2.connect(self.neon_url)
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        """UPDATE signals SET feedback = %s
                           WHERE symbol = %s AND engine_name = %s
                             AND direction = %s AND candle_time = %s""",
                        (feedback_type, symbol, engine_name, direction, int(candle_time))
                    )
                    if cursor.rowcount == 0:
                        raise ValueError("Signal not found for feedback")
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.error("Feedback save error: %s", e)
            raise

    def update_signal_outcomes_batch(self, history_by_symbol: Dict[str, List[Any]]):
        """Record objective 3- and 6-candle outcomes using one Neon connection per scan."""
        if not self.neon_url or not history_by_symbol:
            return 0
        try:
            ordered_histories = {
                symbol: sorted(rows, key=lambda item: item.timestamp)
                for symbol, rows in history_by_symbol.items()
            }
            with closing(psycopg2.connect(self.neon_url)) as conn:
                with conn:
                    with conn.cursor() as cursor:
                        cursor.execute(
                            """SELECT id, symbol, candle_time, direction, indicators
                               FROM signals
                               WHERE created_at >= now() - interval '1 day'
                                 AND indicators ? 'entry_price'
                                 AND COALESCE((indicators->>'outcome_6c_complete')::boolean, FALSE)=FALSE"""
                        )
                        rows = cursor.fetchall()
                        updated = 0
                        for signal_id, symbol, candle_time, direction, raw_indicators in rows:
                            ordered = ordered_histories.get(symbol)
                            if not ordered:
                                continue
                            snapshot = raw_indicators if isinstance(raw_indicators, dict) else {}
                            try:
                                entry = float(snapshot["entry_price"])
                                entry_time = int(snapshot.get("entry_candle_time", candle_time))
                            except (KeyError, TypeError, ValueError):
                                continue
                            if entry <= 0 or int(ordered[-1].timestamp) <= entry_time:
                                continue
                            forward = [bar for bar in ordered if int(bar.timestamp) > entry_time][:6]
                            if not forward:
                                continue
                            outcome_patch = {}
                            for horizon in (3, 6):
                                if len(forward) < horizon or f"outcome_{horizon}c" in snapshot:
                                    continue
                                window = forward[:horizon]
                                sign = 1.0 if direction == "LONG" else -1.0
                                close_return = sign * (float(window[-1].close) - entry) / entry * 100.0
                                favorable, adverse = [], []
                                for bar in window:
                                    if direction == "LONG":
                                        favorable.append((float(bar.high) - entry) / entry * 100.0)
                                        adverse.append((float(bar.low) - entry) / entry * 100.0)
                                    else:
                                        favorable.append((entry - float(bar.low)) / entry * 100.0)
                                        adverse.append((entry - float(bar.high)) / entry * 100.0)
                                outcome_patch[f"outcome_{horizon}c"] = {
                                    "candles": horizon,
                                    "return_pct": round(close_return, 5),
                                    "mfe_pct": round(max(favorable), 5),
                                    "mae_pct": round(min(adverse), 5),
                                    "observed_through": int(window[-1].timestamp),
                                }
                                if horizon == 6:
                                    outcome_patch["outcome_6c_complete"] = True
                            if outcome_patch:
                                cursor.execute(
                                    "UPDATE signals SET indicators=COALESCE(indicators,'{}'::jsonb) || %s::jsonb WHERE id=%s",
                                    (json.dumps(outcome_patch), signal_id),
                                )
                                updated += 1
            return updated
        except Exception:
            logger.exception("Batch objective signal outcome update failed")
            return 0

    def get_open_risk_symbols(self) -> List[str]:
        """Return symbols with unresolved SL/TP plans so rotation cannot starve tracking."""
        if not self.neon_url:
            return []
        try:
            with closing(psycopg2.connect(self.neon_url)) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        """SELECT DISTINCT symbol FROM signals
                           WHERE indicators ? 'risk_sl'
                             AND COALESCE((indicators->>'risk_terminal')::boolean, FALSE)=FALSE
                           ORDER BY symbol"""
                    )
                    return [str(row[0]) for row in cursor.fetchall()]
        except Exception:
            logger.exception("Could not load open risk-tracker symbols")
            return []

    def update_risk_tracker_batch(self, history_by_symbol: Dict[str, List[Any]]) -> int:
        """Resolve one-target SL/2R outcomes from forward completed 5m candles.

        New plans use risk_tp and terminate at -1R (SL) or +2R (TP).
        Older persisted TP1/TP2 plans remain readable during their migration window.
        """
        if not self.neon_url or not history_by_symbol:
            return 0
        try:
            ordered_histories = {
                symbol: sorted(rows, key=lambda item: item.timestamp)
                for symbol, rows in history_by_symbol.items()
            }
            updated = 0
            with closing(psycopg2.connect(self.neon_url)) as conn:
                with conn:
                    with conn.cursor() as cursor:
                        cursor.execute(
                            """SELECT id, symbol, direction, candle_time, indicators
                               FROM signals
                               WHERE indicators ? 'risk_sl'
                                 AND COALESCE((indicators->>'risk_terminal')::boolean, FALSE)=FALSE
                               ORDER BY created_at ASC"""
                        )
                        rows = cursor.fetchall()
                        for signal_id, symbol, direction, signal_candle_time, raw_indicators in rows:
                            bars = ordered_histories.get(symbol)
                            if not bars:
                                continue
                            snapshot = raw_indicators if isinstance(raw_indicators, dict) else {}
                            try:
                                entry = float(snapshot["entry_price"])
                                stop = float(snapshot["risk_sl"])
                                risk_distance = float(snapshot["risk_distance"])
                                entry_time = int(snapshot.get("entry_candle_time") or signal_candle_time)
                                processed_through = int(snapshot.get("risk_processed_through", entry_time))
                                state = str(snapshot.get("risk_state", "open"))
                                realized_r = float(snapshot.get("risk_realized_r", 0.0))
                                legacy = "risk_tp" not in snapshot
                                target = float(snapshot.get("risk_tp") or snapshot.get("risk_tp2") or snapshot.get("risk_tp1"))
                            except (KeyError, TypeError, ValueError, OverflowError):
                                logger.warning("Risk tracker skipped malformed signal id=%s", signal_id)
                                continue
                            if entry <= 0 or risk_distance <= 0 or target <= 0 or direction not in ("LONG", "SHORT"):
                                continue
                            if state not in (("open", "tp1_partial") if legacy else ("open",)):
                                continue

                            events = list(snapshot.get("risk_events") or [])
                            for bar in bars:
                                bar_time = int(bar.timestamp)
                                if bar_time <= processed_through or bar_time <= entry_time:
                                    continue
                                high, low = float(bar.high), float(bar.low)
                                active_stop = entry if legacy and state == "tp1_partial" else stop
                                if direction == "LONG":
                                    stop_hit, target_hit = low <= active_stop, high >= target
                                else:
                                    stop_hit, target_hit = high >= active_stop, low <= target

                                # OHLC candles cannot reveal path order; choose stop first.
                                if stop_hit:
                                    if legacy and state == "tp1_partial":
                                        event, state, realized_r = "legacy_breakeven_after_tp1", "breakeven_hit", 0.5
                                    else:
                                        event, state, realized_r = "sl_hit", "sl_hit", -1.0
                                elif target_hit:
                                    if legacy and state == "tp1_partial":
                                        event, state, realized_r = "legacy_tp2_after_tp1", "tp2_hit", 1.5
                                    else:
                                        event, state = "tp_hit", "tp_hit"
                                        realized_r = float(snapshot.get("risk_reward_ratio", 2.0))
                                else:
                                    event = None

                                # Match the backtest's finite holding horizon. Once the
                                # configured number of completed 5m candles has elapsed,
                                # close at that candle's close instead of tracking forever.
                                max_holding = max(1, int(getattr(self.config, "MAX_HOLDING_CANDLES", 288)))
                                if event is None and bar_time - entry_time >= max_holding * 300:
                                    close_price = float(bar.close)
                                    signed_move = (
                                        close_price - entry if direction == "LONG"
                                        else entry - close_price
                                    )
                                    realized_r = signed_move / risk_distance
                                    state = "max_holding"
                                    event = "max_holding"
                                    snapshot["risk_exit_price"] = close_price

                                processed_through = bar_time
                                if event:
                                    event_record = {"event": event, "candle_time": bar_time}
                                    if event == "max_holding":
                                        event_record["exit_price"] = float(bar.close)
                                    events.append(event_record)
                                    break

                            original_processed = int(snapshot.get("risk_processed_through", entry_time))
                            if processed_through != original_processed or events:
                                terminal = state in ("sl_hit", "tp_hit", "breakeven_hit", "tp2_hit", "max_holding")
                                patch = {
                                    "risk_state": state,
                                    "risk_terminal": terminal,
                                    "risk_processed_through": processed_through,
                                    "risk_realized_r": round(realized_r, 4),
                                    "risk_events": events,
                                }
                                cursor.execute(
                                    """UPDATE signals
                                       SET indicators=COALESCE(indicators,'{}'::jsonb) || %s::jsonb
                                       WHERE id=%s""",
                                    (json.dumps(patch), signal_id),
                                )
                                updated += 1
            return updated
        except Exception:
            logger.exception("Batch SL/TP risk tracker update failed")
            return 0

    def get_stats(self) -> Dict[str, Any]:
        """Return today's UTC feedback/training summary and per-engine evidence.

        Feedback is user-labelled entry quality, not a substitute for measured
        forward-price outcomes. Timing guidance is withheld until sample size
        is sufficient; no thresholds or indicator rules are changed here.
        """
        if not self.neon_url:
            return {"status": "unavailable", "reason": "Neon is not configured"}
        try:
            with closing(psycopg2.connect(self.neon_url)) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        """SELECT
                             COUNT(*) AS signals_today,
                             COUNT(*) FILTER (WHERE feedback IS NOT NULL) AS feedback_count,
                             COUNT(*) FILTER (WHERE feedback='good_entry') AS good_entry,
                             COUNT(*) FILTER (WHERE feedback='too_early') AS too_early,
                             COUNT(*) FILTER (WHERE feedback='too_late') AS too_late,
                             COUNT(*) FILTER (WHERE feedback='bad_signal') AS bad_signal
                           FROM signals
                           WHERE created_at >=
                             (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')"""
                    )
                    summary_row = cursor.fetchone()
                    cursor.execute(
                        """SELECT
                             COUNT(*) FILTER (WHERE indicators ? 'outcome_3c') AS completed_3c,
                             COUNT(*) FILTER (WHERE indicators ? 'outcome_6c') AS completed_6c,
                             COUNT(*) FILTER (
                               WHERE (indicators->'outcome_3c'->>'return_pct')::numeric > 0
                             ) AS positive_3c,
                             AVG((indicators->'outcome_3c'->>'return_pct')::numeric) AS avg_return_3c,
                             AVG((indicators->'outcome_3c'->>'mfe_pct')::numeric) AS avg_mfe_3c,
                             AVG((indicators->'outcome_3c'->>'mae_pct')::numeric) AS avg_mae_3c,
                             AVG((indicators->'outcome_6c'->>'return_pct')::numeric) AS avg_return_6c
                           FROM signals
                           WHERE created_at >=
                             (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')
                             AND indicators ? 'outcome_3c'"""
                    )
                    outcome_row = cursor.fetchone()
                    cursor.execute(
                        """SELECT
                             COUNT(*) AS plans,
                             COUNT(*) FILTER (WHERE indicators->>'risk_state'='sl_hit') AS sl_hits,
                             COUNT(*) FILTER (WHERE indicators->>'risk_state' IN ('tp_hit','tp2_hit')) AS tp_hits,
                             COUNT(*) FILTER (WHERE COALESCE((indicators->>'risk_terminal')::boolean,FALSE)) AS finalized,
                             COUNT(*) FILTER (WHERE NOT COALESCE((indicators->>'risk_terminal')::boolean,FALSE)) AS active,
                             AVG((indicators->>'risk_realized_r')::numeric) FILTER
                               (WHERE COALESCE((indicators->>'risk_terminal')::boolean,FALSE)) AS avg_realized_r
                           FROM signals
                           WHERE created_at >=
                             (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')
                             AND indicators ? 'risk_sl'"""
                    )
                    risk_row = cursor.fetchone()
                    cursor.execute(
                        """SELECT trim(engine_part) AS engine,
                                  COUNT(*) AS reviewed,
                                  COUNT(*) FILTER (WHERE feedback='good_entry') AS good_entry,
                                  COUNT(*) FILTER (WHERE feedback='too_early') AS too_early,
                                  COUNT(*) FILTER (WHERE feedback='too_late') AS too_late,
                                  COUNT(*) FILTER (WHERE feedback='bad_signal') AS bad_signal
                           FROM signals
                           CROSS JOIN LATERAL regexp_split_to_table(engine_name, E'\\\\+') AS engine_parts(engine_part)
                           WHERE created_at >=
                             (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')
                             AND feedback IS NOT NULL
                           GROUP BY trim(engine_part)
                           ORDER BY reviewed DESC, engine ASC"""
                    )
                    engine_rows = cursor.fetchall()
            keys = ("signals_today", "feedback_count", "good_entry", "too_early", "too_late", "bad_signal")
            summary = {key: int(value or 0) for key, value in zip(keys, summary_row)}
            samples = summary["feedback_count"]
            timing_delta = summary["too_late"] - summary["too_early"]
            if samples < 20:
                timing_guidance = "collect_more_feedback"
            elif timing_delta >= max(3, int(samples * 0.15)):
                timing_guidance = "entry_too_late_review_earlier_confirmation"
            elif timing_delta <= -max(3, int(samples * 0.15)):
                timing_guidance = "entry_too_early_review_confirmation"
            else:
                timing_guidance = "timing_feedback_balanced"
            return {
                "date_utc": datetime.now(timezone.utc).date().isoformat(),
                "summary": summary,
                "risk_tracking": {
                    "plans_today": int(risk_row[0] or 0),
                    "sl_hits": int(risk_row[1] or 0),
                    "tp_hits": int(risk_row[2] or 0),
                    "finalized": int(risk_row[3] or 0),
                    "active": int(risk_row[4] or 0),
                    "average_realized_r": round(float(risk_row[5] or 0), 4),
                    "note": "Simulated single-target candle outcomes; same-candle SL/TP ambiguity is resolved conservatively.",
                },
                "objective_outcomes": {
                    "completed_3c": int(outcome_row[0] or 0),
                    "completed_6c": int(outcome_row[1] or 0),
                    "positive_3c": int(outcome_row[2] or 0),
                    "win_rate_3c_pct": round(
                        100.0 * int(outcome_row[2] or 0) / max(1, int(outcome_row[0] or 0)), 1
                    ),
                    "average_return_3c_pct": round(float(outcome_row[3] or 0), 5),
                    "average_mfe_3c_pct": round(float(outcome_row[4] or 0), 5),
                    "average_mae_3c_pct": round(float(outcome_row[5] or 0), 5),
                    "average_return_6c_pct": round(float(outcome_row[6] or 0), 5),
                },
                "timing_guidance": timing_guidance,
                "timing_adjustment_applied": False,
                "minimum_feedback_for_guidance": 20,
                "per_engine": [
                    {
                        "engine": row[0], "reviewed": int(row[1] or 0),
                        "good_entry": int(row[2] or 0), "too_early": int(row[3] or 0),
                        "too_late": int(row[4] or 0), "bad_signal": int(row[5] or 0),
                    }
                    for row in engine_rows
                ],
                "note": "Feedback-based entry timing review only; no indicator thresholds are modified.",
            }
        except Exception as e:
            logger.exception("Daily training report query failed")
            return {"status": "error", "reason": str(e)}


# --- Factory ---

def create_state_store(config: Any) -> StateStore:
    return StateStore(config)