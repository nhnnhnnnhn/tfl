"""
config.py — Load and validate all environment variables at startup.

Fail fast with a clear message if any required variable is missing
rather than surfacing a confusing error deep inside a connector call.
"""

import logging
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()  # reads .env from the current working directory


def _require(key: str) -> str:
    """Return the value of an env var; raise clearly if it is missing."""
    value = os.getenv(key)
    if not value:
        raise EnvironmentError(
            f"Required environment variable '{key}' is not set. "
            "Copy .env.example → .env and fill in your values."
        )
    return value


@dataclass(frozen=True)
class TflConfig:
    app_key: str


@dataclass(frozen=True)
class ClickHouseConfig:
    host: str
    port: int
    secure: bool
    user: str
    password: str
    database: str


def load_tfl_config() -> TflConfig:
    return TflConfig(app_key=_require("TFL_APP_KEY"))


def load_clickhouse_config() -> ClickHouseConfig:
    return ClickHouseConfig(
        host=_require("CLICKHOUSE_HOST"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        secure=os.getenv("CLICKHOUSE_SECURE", "false").lower() == "true",
        user=_require("CLICKHOUSE_USER"),
        password=_require("CLICKHOUSE_PASSWORD"),
        database=os.getenv("CLICKHOUSE_RAW_DATABASE", "raw"),
    )


def configure_logging() -> None:
    """Set up a simple console logger; level is tunable via LOG_LEVEL env var."""
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
