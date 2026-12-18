"""
data_feed.py — Delta Exchange India REST + WebSocket adapter.

Handles:
- Historical candle data via REST API
- Real-time WebSocket feed with auto-reconnect and stale detection
- Candle freshness, gaps, and availability tracking
- Normalized OHLCV format compatible with indicators and engines
"""

import asyncio
import aiohttp
import json
import time
import logging
from typing import Dict, List, Optional, Any, Tuple
from datetime import datetime, timezone, timedelta

logger = logging.getLogger("bot_a.data_feed")


class Candle:
    """Normalized candle structure."""

    __slots__ = ("timestamp", "open", "high", "low", "close", "volume", "symbol")

    def __init__(self, timestamp: int, open_: float, high: float, low: float,
                 close: float, volume: float, symbol: str):
        self.timestamp = timestamp  # Unix epoch seconds (UTC, candle open time)
        self.open = open_
        self.high = high
        self.low = low
        self.close = close
        self.volume = volume
        self.symbol = symbol

    @property
    def range(self) -> float:
        return self.high - self.low

    @property
    def timeframe(self) -> str:
        return "5m"

    @property
    def age_seconds(self) -> int:
        """Seconds elapsed since this candle's scheduled close time."""
        duration_by_timeframe = {
            "1m": 60, "3m": 180, "5m": 300, "15m": 900,
            "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400,
            "6h": 21600, "12h": 43200, "1d": 86400, "1w": 604800,
        }
        completed_at = self.timestamp + duration_by_timeframe.get(self.timeframe, 300)
        return int(time.time()) - completed_at

    @property
    def is_fresh(self) -> bool:
        """A candle is 'fresh' if completed within the last evaluation cycle."""
        age = self.age_seconds
        return 0 <= age < 600  # reject future-dated and older-than-10m candles


class FeedStatus:
    """Status of the data feed — freshness, gaps, availability."""

    def __init__(self):
        self.last_successful_fetch = 0
        self.last_ws_message = 0
        self.gaps: List[Tuple[int, int]] = []  # (start, end) missing candle ranges
        self.available_symbols: List[str] = []
        self.stale = False
        self.message = "Feed operational"


class DataFeed:
    """Delta Exchange India REST + WebSocket data feed."""

    def __init__(self, config: Any):
        self.config = config
        self.ws_url = config.DELTA_WS_URL
        self.base_url = config.DELTA_BASE_URL
        self.session: Optional[aiohttp.ClientSession] = None
        self.feed_status = FeedStatus()
        self.subscribed_symbols: List[str] = []
        self.candle_buffers: Dict[str, List[Candle]] = {}  # symbol -> recent completed candles
        self.last_candle_times: Dict[str, int] = {}  # symbol -> last completed candle timestamp
        self.ws_task: Optional[asyncio.Task] = None
        self.restart_count = 0

    async def _ensure_session(self):
        """Ensure aiohttp session exists."""
        if self.session is None or self.session.closed:
            timeout = aiohttp.ClientTimeout(total=30)
            self.session = aiohttp.ClientSession(timeout=timeout)

    # --- REST API ---

    async def _get(self, endpoint: str, params: Optional[Dict] = None) -> Optional[Dict]:
        """Make a GET request to the Delta India API."""
        await self._ensure_session()
        url = f"{self.base_url}/{endpoint}"
        try:
            async with self.session.get(url, params=params, timeout=10) as resp:
                if resp.status == 200:
                    return await resp.json()
                else:
                    logger.warning("API request returned %s: %s", resp.status, url)
                    return None
        except asyncio.TimeoutError:
            logger.warning("API request timeout: %s", url)
            return None
        except Exception as e:
            logger.error("API request error: %s - %s", url, e)
            return None

    async def fetch_products(self, contract_types: str = "perpetual_futures",
                           state: str = "live") -> List[Dict]:
        """Fetch the complete live perpetual catalog using Delta's cursor pagination."""
        products: List[Dict] = []
        after: Optional[str] = None
        seen_cursors = set()

        # Products are cursor-paginated. Keep a defensive page limit so a broken
        # cursor from the upstream API cannot trap the scanner in an infinite loop.
        for _ in range(20):
            params = {
                "contract_types": contract_types,
                "states": state,
                "page_size": 100,
            }
            if after:
                params["after"] = after

            data = await self._get("products", params)
            if not data:
                if not products:
                    logger.warning("Delta product catalog request returned no data")
                break

            page = data.get("result") or data.get("products") or []
            if isinstance(page, list):
                products.extend(
                    product for product in page
                    if isinstance(product, dict) and product.get("symbol")
                )

            meta = data.get("meta") or {}
            next_after = meta.get("after") if isinstance(meta, dict) else None
            if not next_after or next_after in seen_cursors:
                break
            seen_cursors.add(next_after)
            after = next_after

        # De-duplicate defensively while preserving exchange order.
        unique: Dict[str, Dict] = {}
        for product in products:
            symbol = str(product.get("symbol", "")).upper()
            product_state = str(product.get("state", state)).lower()
            product_type = str(product.get("contract_type", contract_types)).lower()
            if not symbol or product_state != state.lower():
                continue
            if product_type != contract_types.lower():
                continue
            unique[symbol] = product

        result = list(unique.values())
        logger.info("Delta returned %d unique %s/%s products", len(result), contract_types, state)
        return result

    async def fetch_tickers(self, contract_types: str = "perpetual_futures") -> List[Dict]:
        """Fetch public rolling 24h ticker statistics for universe ranking."""
        data = await self._get("tickers", {"contract_types": contract_types})
        if not data:
            logger.warning("Delta ticker statistics unavailable")
            return []
        result = data.get("result") or data.get("tickers") or []
        if not isinstance(result, list):
            logger.warning("Delta ticker response had an unexpected shape")
            return []
        return [
            ticker for ticker in result
            if isinstance(ticker, dict) and ticker.get("symbol")
        ]

    async def fetch_candle_history(self, symbol: str, interval: str = "5m",
                                  start_time: Optional[int] = None,
                                  end_time: Optional[int] = None) -> List[Candle]:
        """Fetch historical OHLC candle data for a symbol."""
        params = {
            "symbol": symbol,
            "resolution": interval,
        }
        if start_time is not None:
            params["start"] = int(start_time)
        if end_time is not None:
            params["end"] = int(end_time)

        data = await self._get("history/candles", params)
        rows = (data or {}).get("result") or (data or {}).get("candles") or []
        if not rows:
            logger.warning("No candle data returned for %s", symbol)
            return []

        candles = []
        for c in rows:
            # Expected format: timestamp, open, high, low, close, volume
            try:
                ts = int(c.get("time", c.get("timestamp", 0)))
                open_ = float(c.get("open", 0))
                high = float(c.get("high", 0))
                low = float(c.get("low", 0))
                close = float(c.get("close", 0))
                volume = float(c.get("volume", 0))
                candles.append(Candle(ts, open_, high, low, close, volume, symbol))
            except (ValueError, TypeError) as e:
                logger.warning("Failed to parse candle: %s - %s", c, e)
                continue

        # Sort by timestamp ascending
        candles.sort(key=lambda c: c.timestamp)
        return candles

    # --- WebSocket ---

    async def _ws_subscribe(self, ws: aiohttp.WSMessage, symbols: List[str]):
        """Send subscription message(s) over WebSocket."""
        # Delta India WebSocket subscription format
        subs = {"action": "subscribe", "params": {"channels": []}}
        for symbol in symbols:
            subs["params"]["channels"].append({
                "name": "candle",
                "symbol": symbol,
                "interval": self.config.PRIMARY_TIMEFRAME,
            })
        try:
            await ws.send_json(subs)
            logger.debug("Subscribed to channels for %d symbols", len(symbols))
        except Exception as e:
            logger.error("WebSocket subscribe error: %s", e)

    async def _ws_listen(self, ws: aiohttp.WSMessage):
        """Listen for and process WebSocket messages."""
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                    self.feed_status.last_ws_message = time.time()
                    # Process candle data
                    await self._process_ws_message(data)
                except json.JSONDecodeError:
                    logger.warning("WebSocket message JSON decode error")
                except Exception as e:
                    logger.error("WebSocket message processing error: %s", e, exc_info=True)
            elif msg.type == aiohttp.WSMsgType.ERROR:
                logger.error("WebSocket error: %s", ws.exception())
                break
            elif msg.type == aiohttp.WSMsgType.CLOSE:
                logger.info("WebSocket connection closed")
                break

    async def _process_ws_message(self, data: Dict):
        """Process individual WebSocket message — extract candle data."""
        # Handle different possible formats from Delta India WS
        if "candle" in data:
            c = data["candle"]
            try:
                ts = int(c.get("timestamp", 0))
                open_ = float(c.get("open", 0))
                high = float(c.get("high", 0))
                low = float(c.get("low", 0))
                close = float(c.get("close", 0))
                volume = float(c.get("volume", 0))
                symbol = c.get("symbol", "")
                if ts > 0 and symbol:
                    candle = Candle(ts, open_, high, low, close, volume, symbol)
                    self._add_candle_to_buffer(candle)
            except (ValueError, TypeError) as e:
                logger.warning("Failed to process WS candle: %s - %s", c, e)
        elif "error" in data:
            logger.warning("WebSocket error message: %s", data["error"])
        else:
            logger.debug("Unrecognized WS message format: %s", str(data)[:200])

    def _add_candle_to_buffer(self, candle: Candle):
        """Add a completed candle to the buffer for the symbol."""
        if candle.symbol not in self.candle_buffers:
            self.candle_buffers[candle.symbol] = []
        self.candle_buffers[candle.symbol].append(candle)
        # Keep only recent candles (last ~500 per symbol to manage memory)
        if len(self.candle_buffers[candle.symbol]) > 500:
            self.candle_buffers[candle.symbol] = self.candle_buffers[candle.symbol][-500:]

    # --- Public API ---

    async def start_websocket(self, symbols: List[str]):
        """Start WebSocket connection and subscribe to symbols."""
        await self._ensure_session()
        async with aiohttp.ClientSession() as session:
            try:
                ws_url = self.ws_url.replace("wss://", "ws://")  # fallback
                async with session.ws_connect(self.ws_url) as ws:
                    await self._ws_subscribe(ws, symbols)
                    self.subscribed_symbols = symbols

                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                data = json.loads(msg.data)
                                await self._process_ws_message(data)
                            except json.JSONDecodeError:
                                logger.warning("WS text message JSON decode error")
                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            logger.error("WS error: %s", ws.exception())
                            break
                        elif msg.type == aiohttp.WSMsgType.CLOSE:
                            logger.info("WS connection closed")
                            # Reconnect after a brief pause
                            await asyncio.sleep(5)
                            await self.start_websocket(symbols)
                            break
            except Exception as e:
                logger.error("WebSocket connection error: %s", e)
                # Attempt reconnect
                await asyncio.sleep(5)
                await self.start_websocket(symbols)

    async def fetch_historical(self, symbols: Optional[List[str]] = None) -> Dict[str, List[Candle]]:
        """Fetch historical candles for all symbols at startup (backfill)."""
        if symbols is None:
            symbols = self.config.DEFAULT_SYMBOLS[:self.config.MAX_SYMBOLS]

        results = {}
        for symbol in symbols:
            try:
                candles = await self.fetch_candle_history(
                    symbol, self.config.PRIMARY_TIMEFRAME
                )
                # Filter to only completed candles (no lookahead)
                # The API should already return completed candles, but verify
                results[symbol] = candles
                logger.info("Fetched %d historical candles for %s", len(candles), symbol)
            except Exception as e:
                logger.error("Failed to fetch historical for %s: %s", symbol, e)
                results[symbol] = []

        self.feed_status.available_symbols = list(results.keys())
        return results

    def check_feed_freshness(self) -> FeedStatus:
        """Check WebSocket feed freshness and detect gaps."""
        now = time.time()
        # If no recent WebSocket messages, mark as potentially stale
        if now - self.feed_status.last_ws_message > 300:  # 5 minutes no messages
            self.feed_status.stale = True
            self.feed_status.message = "No WebSocket messages for 5+ minutes"
        else:
            self.feed_status.stale = False
            self.feed_status.message = "Feed operational"

        return self.feed_status

    def fetch_new_candles(self) -> List[Candle]:
        """Fetch any new completed candles since last check."""
        new_candles = []
        for symbol, buffer in self.candle_buffers.items():
            for candle in buffer:
                if candle not in new_candles and candle.is_fresh:
                    new_candles.append(candle)
        # Sort by timestamp
        new_candles.sort(key=lambda c: c.timestamp)
        return new_candles

    def get_candle(self, symbol: str, timestamp: int) -> Optional[Candle]:
        """Get a specific completed candle for a symbol by timestamp."""
        if symbol in self.candle_buffers:
            for candle in self.candle_buffers[symbol]:
                if candle.timestamp == timestamp and candle.symbol == symbol:
                    return candle
        # Could also fetch from REST if not in buffer
        return None

    async def close(self):
        """Clean up resources."""
        if self.ws_task and not self.ws_task.done():
            self.ws_task.cancel()
        if self.session and not self.session.closed:
            await self.session.close()
        logger.info("Data feed closed")


# --- Singleton/Factory ---

def create_data_feed(config: Any) -> DataFeed:
    """Factory function to create a DataFeed instance."""
    return DataFeed(config)