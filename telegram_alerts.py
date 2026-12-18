"""
telegram_alerts.py — Reliable Telegram alert formatting/delivery with HMAC-signed feedback.

Per main requirements:
- Telegram is send-only. Never use getUpdates/polling, and never set or delete a webhook.
- Each signal has URL buttons: Good entry / Too early / Too late / Bad signal
- Sign links with HMAC using a secret environment variable and reject invalid ones.
- Save one feedback per signal (a later tap replaces it) and show a short "Saved" page.
- If Telegram fails or rate-limits, keep it in a priority queue (newest first) until delivered. Never delete it. Mark late ones with the original time.
"""

import hmac
import hashlib
import json
import logging
import os
import time
import urllib.parse
from typing import Any, Dict, Optional
from datetime import datetime, timezone
import requests

logger = logging.getLogger("bot_a.telegram")


class TelegramAlerts:
    """Send-only Telegram alerts with HMAC-signed feedback links."""

    def __init__(self, config: Any):
        self.config = config
        self.bot_token = config.TELEGRAM_BOT_TOKEN
        self.chat_id = config.TELEGRAM_CHAT_ID
        self.hmac_secret = config.TELEGRAM_HMAC_SECRET.encode()

        if not self.bot_token or not self.chat_id:
            logger.warning("Telegram not configured — signals will not be sent")

    def _sign(self, payload: Dict[str, Any]) -> str:
        """Create HMAC-SHA256 signature for feedback link."""
        # Create a deterministic string from the payload
        data = json.dumps(payload, separators=(',', ':'), sort_keys=True)
        return hmac.new(self.hmac_secret, data.encode(), hashlib.sha256).hexdigest()[:16]

    def _verify_signature(self, payload: Dict[str, Any], signature: str) -> bool:
        """Verify HMAC signature for feedback link."""
        expected = self._sign(payload)
        return hmac.compare_digest(expected, signature)

    def _feedback_url(self) -> str:
        """Return the validated absolute feedback endpoint URL."""
        from urllib.parse import urlsplit
        configured = (
            os.environ.get("FEEDBACK_BASE_URL")
            or getattr(self.config, "FEEDBACK_BASE_URL", "")
            or "https://momentum-hunter-4rtr.onrender.com/fb"
        ).strip()
        parsed = urlsplit(configured)
        if parsed.scheme != "https" or not parsed.netloc or parsed.query or parsed.fragment:
            raise ValueError("FEEDBACK_BASE_URL must be an absolute HTTPS URL without query or fragment")
        if not parsed.path.rstrip("/").endswith("/fb"):
            raise ValueError("FEEDBACK_BASE_URL path must end with /fb")
        return configured.rstrip("/")

    def _build_feedback_links(self, signal: Any) -> Dict[str, str]:
        """Build HMAC-signed feedback links for the 4 options."""
        base_url = self._feedback_url()

        # Signal ID for tracking: use dedup key as base
        signal_id = f"{signal.symbol}:{signal.engine_name}:{signal.direction}:{signal.candle_time}"
        signal_id = signal_id.replace(":", "_")

        links = {}
        for option in ["good_entry", "too_early", "too_late", "bad_signal"]:
            payload = {
                "sid": signal_id,
                "v": option,
                "ts": int(time.time()),
            }
            sig = self._sign(payload)
            query = urllib.parse.urlencode({**payload, "sig": sig})
            links[option] = f"{base_url}?{query}"

        return links

    def format_signal_message(self, signal: Any) -> Dict[str, Any]:
        """Format a signal for Telegram with inline keyboard buttons."""
        direction_emoji = "🟢" if signal.direction == "LONG" else "🔴"

        # TradingView link
        tv_symbol = f"DELTAIN:{signal.symbol}.P"
        tv_link = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"

        # Feedback links
        fb_links = self._build_feedback_links(signal)

        risk = dict(getattr(signal, "indicators_ctx", {}) or {})
        entry = float(risk.get("entry_price") or 0.0)
        stop = float(risk.get("risk_sl") or 0.0)
        target = float(risk.get("risk_tp") or risk.get("risk_tp2") or 0.0)
        rr = float(risk.get("risk_reward_ratio") or 2.0)
        text = (
            f"{direction_emoji} <b>Signal: {signal.symbol} {signal.direction}</b>\n"
            f"Engine: <b>{signal.engine_name}</b>\n"
            f"Score: <b>{signal.score:.1f}/10</b> (threshold: {signal.threshold})\n"
            f"Time: <code>{datetime.fromtimestamp(signal.candle_time, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}</code> UTC\n"
            f"Entry: <code>{entry:.8g}</code>\n"
            f"Stop-loss: <code>{stop:.8g}</code>\n"
            f"Take-profit ({rr:g}R): <code>{target:.8g}</code>\n"
            f"Risk/Reward: <b>1:{rr:g}</b>\n\n"
            f"📊 <a href=\"{tv_link}\">Open TradingView Chart</a>"
        )

        # Inline keyboard with 4 feedback buttons + chart link
        keyboard = {
            "inline_keyboard": [
                [
                    {"text": "✅ Good entry", "url": fb_links["good_entry"]},
                    {"text": "⏰ Too early", "url": fb_links["too_early"]},
                ],
                [
                    {"text": "⏳ Too late", "url": fb_links["too_late"]},
                    {"text": "❌ Bad signal", "url": fb_links["bad_signal"]},
                ],
                [
                    {"text": "📈 Open Chart", "url": tv_link},
                ],
            ]
        }

        return {
            "text": text,
            "parse_mode": "HTML",
            "reply_markup": json.dumps(keyboard),
            "disable_web_page_preview": False,
        }

    def send(self, signal: Any) -> bool:
        """Send a signal via Telegram with inline keyboard.

        Returns True if sent successfully, False otherwise.
        """
        if not self.bot_token or not self.chat_id:
            logger.warning("Telegram not configured, skipping send")
            return False

        message = self.format_signal_message(signal)
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"

        try:
            resp = requests.post(url, json={
                "chat_id": self.chat_id,
                **message
            }, timeout=10)

            if resp.status_code == 200:
                logger.info(
                    "Telegram signal delivered: %s %s engine=%s",
                    signal.symbol, signal.direction, signal.engine_name,
                )
                return True
            elif resp.status_code == 429:  # Rate limited
                logger.warning("Telegram rate limited (429). Will queue for retry.")
                return False
            else:
                logger.error("Telegram send failed: %s - %s", resp.status_code, resp.text)
                return False

        except Exception as e:
            logger.error("Telegram send error: %s", e)
            return False

    def send_raw(self, signal_data: Dict[str, Any]) -> bool:
        """Send a raw signal dict (from unsent queue)."""
        if not self.bot_token or not self.chat_id:
            return False

        direction = signal_data.get("direction", "LONG")
        score = signal_data.get("score", 0)
        signal_id = signal_data.get("sid") or (
            f"{signal_data.get('symbol', '')}_{signal_data.get('engine_name', '')}_"
            f"{direction}_{signal_data.get('candle_time', 0)}"
        )

        direction_emoji = "🟢" if direction == "LONG" else "🔴"
        is_late = signal_data.get("is_late", False)

        tv_symbol = f"DELTAIN:{signal_data.get('symbol', '')}.P"
        tv_link = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"

        fb_links = {}
        base_url = self._feedback_url()
        for option in ["good_entry", "too_early", "too_late", "bad_signal"]:
            payload = {
                "sid": signal_id,
                "v": option,
                "ts": int(time.time()),
            }
            sig = self._sign(payload)
            query = urllib.parse.urlencode({**payload, "sig": sig})
            fb_links[option] = f"{base_url}?{query}"

        risk = dict(signal_data.get("indicators_ctx") or signal_data.get("indicators") or {})
        entry = float(risk.get("entry_price") or 0.0)
        stop = float(risk.get("risk_sl") or 0.0)
        target = float(risk.get("risk_tp") or risk.get("risk_tp2") or 0.0)
        rr = float(risk.get("risk_reward_ratio") or 2.0)
        text = (
            f"{direction_emoji} <b>Signal: {signal_data.get('symbol', '')} {direction}</b>\n"
            f"Engine: <b>{signal_data.get('engine_name', '')}</b>\n"
            f"Score: <b>{score:.1f}/10</b> (threshold: {signal_data.get('threshold', 7)})\n"
            f"Entry: <code>{entry:.8g}</code>\n"
            f"Stop-loss: <code>{stop:.8g}</code>\n"
            f"Take-profit ({rr:g}R): <code>{target:.8g}</code>\n"
            f"Risk/Reward: <b>1:{rr:g}</b>\n"
        )
        if is_late:
            text += f"⚠️ <b>Delayed delivery (originally {datetime.fromtimestamp(signal_data.get('candle_time', 0), tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')})</b>\n"
        text += f"\n📊 <a href=\"{tv_link}\">Open TradingView Chart</a>"

        keyboard = {
            "inline_keyboard": [
                [
                    {"text": "✅ Good entry", "url": fb_links["good_entry"]},
                    {"text": "⏰ Too early", "url": fb_links["too_early"]},
                ],
                [
                    {"text": "⏳ Too late", "url": fb_links["too_late"]},
                    {"text": "❌ Bad signal", "url": fb_links["bad_signal"]},
                ],
                [
                    {"text": "📈 Open Chart", "url": tv_link},
                ],
            ]
        }

        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        try:
            resp = requests.post(url, json={
                "chat_id": self.chat_id,
                "text": text,
                "parse_mode": "HTML",
                "reply_markup": json.dumps(keyboard),
                "disable_web_page_preview": False,
            }, timeout=10)
            if resp.status_code == 200:
                logger.info("Queued Telegram signal delivered: %s %s", signal_data.get("symbol"), direction)
                return True
            logger.error("Queued Telegram send failed: %s - %s", resp.status_code, resp.text)
            return False
        except Exception as e:
            logger.error("Telegram raw send error: %s", e)
            return False


# --- Web Feedback Endpoint ---

def create_feedback_handler(state_store: Any, telegram: TelegramAlerts):
    """Create Flask handler for /fb feedback endpoint."""
    from flask import Flask, request, render_template_string

    app = Flask(__name__)

    SAVED_PAGE = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Feedback Saved</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
                   max-width: 400px; margin: 50px auto; padding: 20px; text-align: center; }
            .saved { color: #28a745; font-size: 24px; margin: 20px 0; }
            .detail { color: #666; font-size: 14px; }
        </style>
    </head>
    <body>
        <div class="saved">✅ Saved</div>
        <div class="detail">Feedback: {{feedback}}<br>Signal: {{signal_id}}</div>
    </body>
    </html>
    """

    ERROR_PAGE = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Invalid Feedback</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
                   max-width: 400px; margin: 50px auto; padding: 20px; text-align: center; }
            .error { color: #dc3545; font-size: 24px; margin: 20px 0; }
        </style>
    </head>
    <body>
        <div class="error">❌ Invalid or expired link</div>
    </body>
    </html>
    """

    CONFIRM_PAGE = """
    <!DOCTYPE html><html><head><title>Confirm feedback</title>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>body{font-family:system-ui,sans-serif;max-width:420px;margin:48px auto;padding:20px;text-align:center}
    button{padding:12px 22px;font-size:16px;border:0;border-radius:8px;background:#1769aa;color:white}</style>
    </head><body><h3>Confirm signal feedback</h3>
    <p>Record <b>{{feedback}}</b> for signal <code>{{signal_id}}</code>?</p>
    <form method="post" action="/fb">
      <input type="hidden" name="sid" value="{{sid}}">
      <input type="hidden" name="v" value="{{vote}}">
      <input type="hidden" name="ts" value="{{ts}}">
      <input type="hidden" name="sig" value="{{sig}}">
      <button type="submit">Confirm feedback</button>
    </form></body></html>
    """

    @app.route("/fb", methods=["GET", "POST"])
    def feedback():
        """GET displays a confirmation page; only an explicit POST stores feedback."""
        values = request.args if request.method == "GET" else request.form
        sid = values.get("sid", "")
        vote = values.get("v", "")
        raw_ts = values.get("ts", "")
        sig = values.get("sig", "")
        allowed = {"good_entry", "too_early", "too_late", "bad_signal"}
        try:
            timestamp = int(raw_ts)
        except (TypeError, ValueError):
            return render_template_string(ERROR_PAGE), 400
        if not sid or vote not in allowed or abs(int(time.time()) - timestamp) > 7 * 24 * 3600:
            return render_template_string(ERROR_PAGE), 400
        payload = {"sid": sid, "v": vote, "ts": timestamp}
        if not telegram._verify_signature(payload, sig):
            return render_template_string(ERROR_PAGE), 400

        if request.method == "GET":
            response = app.make_response(render_template_string(
                CONFIRM_PAGE, feedback=vote.replace("_", " "), signal_id=sid,
                sid=sid, vote=vote, ts=timestamp, sig=sig
            ))
            response.headers["Cache-Control"] = "no-store"
            response.headers["X-Robots-Tag"] = "noindex, nofollow"
            return response

        try:
            state_store.save_feedback(sid, vote)
            return render_template_string(SAVED_PAGE, feedback=vote, signal_id=sid), 200
        except Exception as e:
            logger.error("Feedback save error: %s", e)
            return render_template_string(ERROR_PAGE), 500

    @app.route("/stats")
    def stats_page():
        """Protected stats page — requires secret key."""
        key = request.args.get("key", "")
        if key != os.environ.get("STATS_SECRET_KEY", ""):
            return "Unauthorized", 401

        stats = state_store.get_stats()
        return json.dumps(stats, indent=2)

    @app.route("/report")
    def report_page():
        """Protected report page with POST button for approval."""
        key = request.args.get("key", "")
        if key != os.environ.get("REPORT_SECRET_KEY", ""):
            return "Unauthorized", 401

        # TODO: Render report with old vs new results, POST button to approve changes
        return "Report page - to be implemented"

    return app


# --- Factory ---

def create_telegram_alerts(config: Any) -> TelegramAlerts:
    return TelegramAlerts(config)