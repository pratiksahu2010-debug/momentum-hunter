-- schema.sql — Database schema for Neon Postgres (persistent storage)
-- and SQLite (local ephemeral state)

-- ============================================================
-- NEON POSTGRES (Persistent Storage)
-- ============================================================

-- Signals table: stores every signal with indicator values at signal time
CREATE TABLE IF NOT EXISTS signals (
    id SERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    engine_name TEXT NOT NULL,  -- 'A1' through 'A8'
    direction TEXT NOT NULL,     -- 'LONG' or 'SHORT'
    candle_time BIGINT NOT NULL, -- Unix timestamp of the signal candle
    score REAL NOT NULL,         -- 1-10 normalized score
    threshold REAL NOT NULL,     -- threshold that was used
    details TEXT,                -- human-readable details
    indicators JSONB,            -- indicator values at signal time
    feedback TEXT,               -- 'good_entry' | 'too_early' | 'too_late' | 'bad_signal'
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for common queries
CREATE INDEX IF NOT EXISTS idx_signals_symbol ON signals(symbol);
CREATE INDEX IF NOT EXISTS idx_signals_engine ON signals(engine_name);
CREATE INDEX IF NOT EXISTS idx_signals_candle_time ON signals(candle_time);
CREATE INDEX IF NOT EXISTS idx_signals_direction ON signals(direction);
CREATE INDEX IF NOT EXISTS idx_signals_feedback ON signals(feedback);

-- Composite index for deduplication check
CREATE UNIQUE INDEX IF NOT EXISTS idx_signals_dedup
    ON signals(symbol, engine_name, direction, candle_time);

-- Engine version history (for entry optimization tracking)
CREATE TABLE IF NOT EXISTS engine_versions (
    id SERIAL PRIMARY KEY,
    engine_name TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    config JSONB NOT NULL,       -- engine configuration at this version
    notes TEXT,                  -- description of changes
    is_active BOOLEAN DEFAULT false,
    approved_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_engine_versions_active
    ON engine_versions(engine_name) WHERE is_active = true;

-- Backtest results (for /report page)
CREATE TABLE IF NOT EXISTS backtest_results (
    id SERIAL PRIMARY KEY,
    engine_name TEXT NOT NULL,
    version INTEGER NOT NULL,
    start_time BIGINT NOT NULL,
    end_time BIGINT NOT NULL,
    total_trades INTEGER,
    win_rate REAL,
    net_expectancy REAL,
    profit_factor REAL,
    max_drawdown REAL,
    avg_win REAL,
    avg_loss REAL,
    results JSONB,               -- detailed per-symbol, per-engine breakdown
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- SQLITE (Local Ephemeral State - survives restarts)
-- ============================================================

-- Signal deduplication: same symbol + engine + direction + candle_time
CREATE TABLE IF NOT EXISTS signal_dedup (
    symbol TEXT NOT NULL,
    engine_name TEXT NOT NULL,
    direction TEXT NOT NULL,
    candle_time INTEGER NOT NULL,
    PRIMARY KEY (symbol, engine_name, direction, candle_time)
);

-- Unsent Telegram alerts queue (newest first)
CREATE TABLE IF NOT EXISTS unsent_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_json TEXT NOT NULL,   -- JSON of the signal data
    created_at INTEGER NOT NULL, -- Unix timestamp
    attempts INTEGER DEFAULT 0,
    last_attempt INTEGER
);

-- Candle state for restart recovery (recent candles per symbol)
CREATE TABLE IF NOT EXISTS candle_state (
    symbol TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume REAL,
    PRIMARY KEY (symbol, timestamp)
);

-- Feed status tracking
CREATE TABLE IF NOT EXISTS feed_status (
    key TEXT PRIMARY KEY,
    value TEXT,
    updated_at INTEGER
);

-- Engine state persistence (for stateful engines like A3, A5, A6)
CREATE TABLE IF NOT EXISTS engine_state (
    engine_name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    state_json TEXT NOT NULL,
    updated_at INTEGER,
    PRIMARY KEY (engine_name, symbol)
);

-- ============================================================
-- VIEWS (for reporting)
-- ============================================================

-- Per-engine performance summary (after 100+ closed signals)
CREATE OR REPLACE VIEW v_engine_performance AS
SELECT
    engine_name,
    COUNT(*) AS total_signals,
    COUNT(feedback) AS feedback_count,
    AVG(score) AS avg_score,
    MIN(created_at) AS first_signal,
    MAX(created_at) AS last_signal
FROM signals
GROUP BY engine_name;

-- Consolidated portfolio view (deduplicated)
CREATE OR REPLACE VIEW v_portfolio_signals AS
SELECT DISTINCT ON (symbol, candle_time, direction)
    s.*,
    -- Pick the highest-scoring engine for attribution
    MAX(score) OVER (PARTITION BY symbol, candle_time, direction) AS best_score,
    STRING_AGG(engine_name, ', ') OVER (PARTITION BY symbol, candle_time, direction) AS engines_fired
FROM signals s
ORDER BY symbol, candle_time, direction, score DESC;