"""
clickhouse_loader.py — Insert flat row dicts into the ClickHouse raw database.

- One connection per loader, over the HTTP interface, so the same code works
  against a local container, an in-cluster Service or an HTTPS Route.
- Each insert_rows call is a single INSERT. Callers should pass a whole run's rows
  at once: many tiny inserts create many small parts, which ClickHouse dislikes.
- dict/list values (raw_payload) are serialised to JSON text here, never in the
  transformers.
"""

import json
import logging
import re
from pathlib import Path
from string import Template
from typing import Any

import clickhouse_connect

from config import ClickHouseConfig

logger = logging.getLogger(__name__)


def _serialize(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value


def split_statements(sql: str) -> list[str]:
    """Split a file of plain DDL. Comments go first, because they may contain semicolons."""
    return [s for s in re.sub(r"--.*", "", sql).split(";") if s.strip()]


class ClickHouseLoader:
    """Load lists of flat row dicts into tables of one ClickHouse database."""

    def __init__(self, config: ClickHouseConfig) -> None:
        self._client = clickhouse_connect.get_client(
            host=config.host,
            port=config.port,
            secure=config.secure,
            username=config.user,
            password=config.password,
            database=config.database,
        )

    def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> int:
        """
        Insert *rows* into *table* and return the number of rows sent.

        Raises on any ClickHouse or network error so the caller can handle it.
        """
        if not rows:
            logger.warning("insert_rows called with empty list for table '%s' — skipping.", table)
            return 0

        columns = list(rows[0].keys())
        data = [[_serialize(row[col]) for col in columns] for row in rows]
        self._client.insert(table, data, column_names=columns)

        logger.info("Loaded %d rows into %s", len(rows), table)
        return len(rows)

    def run_sql_file(self, path: Path, values: dict[str, str] | None = None) -> None:
        """Run each statement of *path*, with ${name} replaced by an escaped value."""
        escaped = {
            k: v.replace("\\", "\\\\").replace("'", "\\'") for k, v in (values or {}).items()
        }
        for statement in split_statements(path.read_text()):
            self._client.command(Template(statement).substitute(escaped))
        logger.info("Ran %s", path.name)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "ClickHouseLoader":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
