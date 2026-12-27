"""
notifications.py — Telegram notification helpers for Airflow callbacks.

Usage in a DAG:
    import sys
    sys.path.insert(0, "/opt/airflow/src")
    from notifications import on_success, on_failure

    with DAG(..., on_success_callback=on_success, on_failure_callback=on_failure):
        ...

Requires two env vars (set in .env / docker-compose):
    TELEGRAM_BOT_TOKEN  — from @BotFather
    TELEGRAM_CHAT_ID    — your personal or group chat ID
                          (get it by messaging @userinfobot)

If either var is missing the functions log a warning and return silently,
so the pipeline keeps running even without Telegram configured.
"""

import logging
import os
from datetime import datetime, timezone

import httpx

logger = logging.getLogger(__name__)

# httpx logs the full request URL, including the bot token, at INFO.
logging.getLogger("httpx").setLevel(logging.WARNING)

_TELEGRAM_API = "https://api.telegram.org"


def _send(message: str) -> None:
    """POST a message to the configured Telegram chat. Swallows all errors."""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")

    if not token or not chat_id:
        logger.warning(
            "Telegram notification skipped — TELEGRAM_BOT_TOKEN or "
            "TELEGRAM_CHAT_ID not set."
        )
        return

    url = f"{_TELEGRAM_API}/bot{token}/sendMessage"
    try:
        response = httpx.post(
            url,
            json={"chat_id": chat_id, "text": message, "parse_mode": "HTML"},
            timeout=10.0,
        )
        response.raise_for_status()
        logger.info("Telegram notification sent.")
    except Exception as exc:
        # Notification failure must never crash the pipeline. Log only the type:
        # httpx error messages contain the URL, and the URL contains the token.
        logger.error("Telegram notification failed: %s", type(exc).__name__)


# ---------------------------------------------------------------------------
# Airflow DAG-level callback functions
# Signature required by Airflow: callback(context: dict) -> None
# ---------------------------------------------------------------------------

def on_success(context: dict) -> None:
    """Called by Airflow when a DAG run completes successfully."""
    dag_id = context["dag"].dag_id
    logical_date = context.get("logical_date") or context.get("execution_date")
    run_id = context.get("run_id", "—")

    # Calculate run duration if data_interval info is available
    duration_str = ""
    ti = context.get("task_instance")
    if ti and hasattr(ti, "start_date") and ti.start_date:
        elapsed = (datetime.now(timezone.utc) - ti.start_date).seconds
        duration_str = f"\nDuration: {elapsed // 60}m {elapsed % 60}s"

    message = (
        f"✅ <b>{dag_id}</b> — pipeline completed\n"
        f"Date: {logical_date}{duration_str}\n"
        f"Run: <code>{run_id}</code>"
    )
    _send(message)


def on_failure(context: dict) -> None:
    """Called by Airflow when any task in the DAG run fails."""
    dag_id = context["dag"].dag_id
    logical_date = context.get("logical_date") or context.get("execution_date")
    run_id = context.get("run_id", "—")

    ti = context.get("task_instance")
    task_id = ti.task_id if ti else "unknown"
    exception = context.get("exception") or "No exception details available"

    message = (
        f"❌ <b>{dag_id}</b> — task failed\n"
        f"Task: <code>{task_id}</code>\n"
        f"Date: {logical_date}\n"
        f"Run: <code>{run_id}</code>\n"
        f"Error: {str(exception)[:300]}"
    )
    _send(message)
