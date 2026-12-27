"""
notifications.py — Telegram message for a failed DAG run.

Needs TELEGRAM_BOT_TOKEN (from @BotFather) and TELEGRAM_CHAT_ID (from @userinfobot).
Without them it logs a warning and does nothing.
"""

import html
import logging
import os

import httpx

logger = logging.getLogger(__name__)

# httpx logs the full request URL, including the bot token, at INFO.
logging.getLogger("httpx").setLevel(logging.WARNING)

_TELEGRAM_API = "https://api.telegram.org"


def notify_failure(dag_id: str, run_id: str) -> None:
    """Send the message. Never raises: the run has already failed for another reason."""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        logger.warning("Telegram skipped: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.")
        return

    text = (
        f"❌ <b>{html.escape(dag_id)}</b> failed\n"
        f"Run: <code>{html.escape(run_id)}</code>"
    )
    try:
        httpx.post(
            f"{_TELEGRAM_API}/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
            timeout=10.0,
        ).raise_for_status()
        logger.info("Telegram message sent.")
    except Exception as exc:
        # Log only the type: httpx error messages contain the URL, and it contains the token.
        logger.error("Telegram message failed: %s", type(exc).__name__)
