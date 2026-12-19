"""Independent runtime configuration for Delta Momentum Hunter."""
import math
import os
from dataclasses import dataclass
from urllib.parse import urlsplit


def _bool(name, default="false"):
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes", "on")


def validate_security_config(config):
    """Fail closed when feedback signing is not protected by a strong secret."""
    secret = str(getattr(config, "TELEGRAM_HMAC_SECRET", "") or "").strip()
    placeholders = {
        "change-this-secret",
        "your-secret",
        "secret",
        "changeme",
        "replace-me",
    }
    if len(secret.encode("utf-8")) < 32 or secret.lower() in placeholders:
        raise ValueError(
            "TELEGRAM_HMAC_SECRET must be set to a unique random value of at least 32 bytes"
        )

    run_secret = str(getattr(config, "RUN_SECRET_KEY", "") or "").strip()
    if run_secret and (
        len(run_secret.encode("utf-8")) < 32 or run_secret.lower() in placeholders
    ):
        raise ValueError(
            "RUN_SECRET_KEY must be at least 32 bytes when configured"
        )


@dataclass(frozen=True)
class Config:
    DELTA_BASE_URL: str = os.getenv("DELTA_BASE_URL", "https://api.india.delta.exchange/v2").rstrip("/")
    DELTA_WS_URL: str = os.getenv("DELTA_WS_URL", "wss://api.india.delta.exchange/ws")
    DEFAULT_SYMBOLS: tuple = tuple(s.strip() for s in os.getenv("DELTA_SYMBOLS", "BTCUSD,ETHUSD,SOLUSD,ADAUSD,XRPUSD,AVAXUSD,DOTUSD,DOGEUSD,MATICUSD,LTCUSD,LINKUSD,UNIUSD,AAVEUSD,ATOMUSD,XLMUSD,EOSUSD,XMRUSD,XTZUSD,NEARUSD,FILUSD,TRXUSD,BCHUSD,BSVUSD,ETCUSD,ZECUSD,MIOTAUSD,ONTUSD,TFUELUSD,ALGOUSD,VETUSD,RUSLUSD,RUSDDUSD,QQQBUSD,SPYBUSD,GLDBUSD,XAUTUSD,SILVERUSD,SLVONUSD").split(",") if s.strip())
    MAX_SYMBOLS: int = max(1, min(80, int(os.getenv("DELTA_MAX_SYMBOLS", "80"))))
    DYNAMIC_SYMBOLS: int = max(0, min(20, int(os.getenv("DELTA_DYNAMIC_SYMBOLS", "20"))))
    PRIMARY_TIMEFRAME: str = os.getenv("PRIMARY_TIMEFRAME", "5m")
    DEFAULT_ALERT_THRESHOLD: int = int(os.getenv("DEFAULT_ALERT_THRESHOLD", "7"))
    A1_ATR_MULTIPLIER: float = float(os.getenv("A1_ATR_MULTIPLIER", "2.0"))
    A1_ROC_WINDOW: int = int(os.getenv("A1_ROC_WINDOW", "5"))
    A1_VOL_EXPANSION: float = float(os.getenv("A1_VOL_EXPANSION", "1.5"))
    A2_REL_VOL: float = float(os.getenv("A2_REL_VOL", "1.8"))
    A2_MIN_BODY_PCT: float = float(os.getenv("A2_MIN_BODY_PCT", "0.5"))
    A3_USE_PDH: bool = _bool("A3_USE_PDH", "true")
    A3_USE_PDL: bool = _bool("A3_USE_PDL", "true")
    A3_USE_PWH: bool = _bool("A3_USE_PWH", "true")
    A3_USE_PWL: bool = _bool("A3_USE_PWL", "true")
    A3_BREAKOUT_QUALITY: str = os.getenv("A3_BREAKOUT_QUALITY", "clean")
    A4_VWAP_LOOKBACK: int = int(os.getenv("A4_VWAP_LOOKBACK", "20"))
    A4_RECLAM_THRESHOLD: float = float(os.getenv("A4_RECLAM_THRESHOLD", "0.001"))
    A5_SQUEEZE_WINDOW: int = int(os.getenv("A5_SQUEEZE_WINDOW", "20"))
    A5_VOL_BREAKOUT_MULT: float = float(os.getenv("A5_VOL_BREAKOUT_MULT", "2.0"))
    A6_ORB_HOURS: int = int(os.getenv("A6_ORB_HOURS", "2"))
    A6_RETEST_ENABLED: bool = _bool("A6_RETEST_ENABLED", "false")
    A6_ONE_SHOT: bool = _bool("A6_ONE_SHOT", "true")
    A7_USE_EMA9: bool = _bool("A7_USE_EMA9", "true")
    A7_USE_EMA21: bool = _bool("A7_USE_EMA21", "false")
    A7_MIN_EXPANSION_PCT: float = float(os.getenv("A7_MIN_EXPANSION_PCT", "0.5"))
    A8_COMPARE_LAST: int = int(os.getenv("A8_COMPARE_LAST", "20"))
    A8_FRESH_EXPANSION: bool = _bool("A8_FRESH_EXPANSION", "true")
    SCORE_MAX: int = 10
    SCORE_DEFAULT: float = float(os.getenv("SCORE_DEFAULT", "5"))
    MAX_VOTES_PER_ENGINE: int = int(os.getenv("MAX_VOTES_PER_ENGINE", "3"))
    NEON_DB_URL: str = os.getenv("NEON_DB_URL", "")
    SQLITE_PATH: str = os.getenv("SQLITE_PATH", "/tmp/delta_momentum_hunter_state.sqlite")
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")
    TELEGRAM_HMAC_SECRET: str = os.getenv("TELEGRAM_HMAC_SECRET", "")
    RUN_SECRET_KEY: str = os.getenv("RUN_SECRET_KEY", "")
    FEEDBACK_BASE_URL: str = os.getenv(
        "FEEDBACK_BASE_URL", "https://momentum-hunter-4rtr.onrender.com/fb"
    ).strip().rstrip("/")
    MAX_HOLDING_CANDLES: int = max(1, int(os.getenv("MAX_HOLDING_CANDLES", "288")))
    RISK_LOOKBACK_CANDLES: int = int(os.getenv("RISK_LOOKBACK_CANDLES", "10"))
    RISK_MIN_HISTORY_CANDLES: int = int(os.getenv("RISK_MIN_HISTORY_CANDLES", "5"))
    RISK_STOP_BUFFER_ATR: float = float(os.getenv("RISK_STOP_BUFFER_ATR", "0.2"))
    # Zero disables an ATR-based stop-width cap; the structural swing remains authoritative.
    RISK_MAX_STOP_ATR: float = float(os.getenv("RISK_MAX_STOP_ATR", "0"))
    # Exhaustion guard: both VWAP stretch and candle-body expansion must be high.
    # Direction-specific overrides allow independent LONG/SHORT calibration; defaults preserve current behavior.
    ENTRY_MAX_VWAP_ATR_LONG: float = float(os.getenv("ENTRY_MAX_VWAP_ATR_LONG", "3.0"))
    ENTRY_MAX_VWAP_ATR_SHORT: float = float(os.getenv("ENTRY_MAX_VWAP_ATR_SHORT", "3.0"))
    ENTRY_MAX_BODY_ATR_LONG: float = float(os.getenv("ENTRY_MAX_BODY_ATR_LONG", "1.5"))
    ENTRY_MAX_BODY_ATR_SHORT: float = float(os.getenv("ENTRY_MAX_BODY_ATR_SHORT", "1.5"))
    ENTRY_EXTREME_VWAP_ATR: float = float(os.getenv("ENTRY_EXTREME_VWAP_ATR", "5.0"))
    EVAL_INTERVAL: int = max(5, int(os.getenv("EVAL_INTERVAL", "300")))
    APP_VERSION: str = os.getenv("APP_VERSION", "1.0.1")

    def __post_init__(self):
        if not 3 <= self.RISK_LOOKBACK_CANDLES <= 100:
            raise ValueError("RISK_LOOKBACK_CANDLES must be between 3 and 100")
        if not 3 <= self.RISK_MIN_HISTORY_CANDLES <= self.RISK_LOOKBACK_CANDLES:
            raise ValueError("RISK_MIN_HISTORY_CANDLES must be between 3 and RISK_LOOKBACK_CANDLES")
        if not math.isfinite(self.RISK_STOP_BUFFER_ATR) or not 0 <= self.RISK_STOP_BUFFER_ATR <= 2:
            raise ValueError("RISK_STOP_BUFFER_ATR must be finite and between 0 and 2")
        if not math.isfinite(self.RISK_MAX_STOP_ATR) or self.RISK_MAX_STOP_ATR < 0:
            raise ValueError("RISK_MAX_STOP_ATR must be finite and non-negative (0 disables the cap)")
        entry_limits = (self.ENTRY_MAX_VWAP_ATR_LONG, self.ENTRY_MAX_VWAP_ATR_SHORT,
                        self.ENTRY_MAX_BODY_ATR_LONG, self.ENTRY_MAX_BODY_ATR_SHORT,
                        self.ENTRY_EXTREME_VWAP_ATR)
        if not all(math.isfinite(value) and value > 0 for value in entry_limits):
            raise ValueError("Entry exhaustion thresholds must be finite and greater than zero")
        if self.PRIMARY_TIMEFRAME != "5m":
            raise ValueError("This bot supports completed 5-minute candles only; set PRIMARY_TIMEFRAME=5m")
        parsed_feedback_url = urlsplit(self.FEEDBACK_BASE_URL)
        if (parsed_feedback_url.scheme != "https" or not parsed_feedback_url.netloc
                or parsed_feedback_url.query or parsed_feedback_url.fragment
                or not parsed_feedback_url.path.rstrip("/").endswith("/fb")):
            raise ValueError("FEEDBACK_BASE_URL must be an absolute HTTPS /fb URL without query or fragment")


config = Config()
DEFAULT_ALERT_THRESHOLD = config.DEFAULT_ALERT_THRESHOLD
PRIMARY_TIMEFRAME = config.PRIMARY_TIMEFRAME
NEON_DB_URL = config.NEON_DB_URL
SQLITE_PATH = config.SQLITE_PATH
TELEGRAM_BOT_TOKEN = config.TELEGRAM_BOT_TOKEN
TELEGRAM_CHAT_ID = config.TELEGRAM_CHAT_ID
TELEGRAM_HMAC_SECRET = config.TELEGRAM_HMAC_SECRET
RUN_SECRET_KEY = config.RUN_SECRET_KEY
EVAL_INTERVAL = config.EVAL_INTERVAL
APP_VERSION = config.APP_VERSION


def get_config():
    return config
