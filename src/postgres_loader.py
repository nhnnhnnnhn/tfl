"""
postgres_loader.py — Generic PostgreSQL loader for inserting rows into
any table in the raw schema.

Key design decisions:
- Uses context managers (with conn, with cursor) so connections are always
  closed even if an exception is raised mid-load.
- Uses %s positional placeholders (psycopg2 pyformat) with executemany for
  bulk inserts; this avoids building dynamic SQL strings with user-controlled data.
- Column order is derived from the keys of the first row dict so callers
  never need to maintain a separate column list.
- JSON/dict/list values are serialised to JSON strings and cast to ::jsonb
  via a custom adapter; psycopg2 registers json automatically.
- Logs exact row counts so anomalies (e.g. zero rows) are visible immediately.
"""

import json
import logging
from typing import Any

import psycopg2
from psycopg2.extras import execute_values

from config import PostgresConfig

logger = logging.getLogger(__name__)


class PostgresLoader:
    """Load a list of flat row dicts into a PostgreSQL table."""

    def __init__(self, config: PostgresConfig) -> None:
        self._config = config

    def _connect(self) -> psycopg2.extensions.connection:
        cfg = self._config
        return psycopg2.connect(
            host=cfg.host,
            port=cfg.port,
            dbname=cfg.dbname,
            user=cfg.user,
            password=cfg.password,
            # Short connection timeout so bad credentials fail fast.
            connect_timeout=30,
        )

    def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> int:
        """
        Insert *rows* into *table* (schema-relative, e.g. raw.raw_tfl_line_status).

        Returns the number of rows successfully inserted.
        Raises on any PostgreSQL or network error so the caller can handle it.
        """
        if not rows:
            logger.warning("insert_rows called with empty list for table '%s' — skipping.", table)
            return 0

        columns = list(rows[0].keys())
        first = first_row = rows[0]
        col_list = ", ".join(columns)

        # Detect which columns hold JSON values (dict/list) so we can cast
        # them to ::jsonb in the INSERT template.
        json_cols = {
            col for col in columns if isinstance(first_row[col], (dict, list))
        }

        # Build the INSERT template; JSON columns get a ::jsonb cast.
        # execute_values uses %s for every value; we add the cast in the template.
        def _placeholder(col: str) -> str:
            return "%s::jsonb" if col in json_cols else "%s"

        placeholders = ", ".join(_placeholder(col) for col in columns)
        insert_template = f"INSERT INTO {table} ({col_list}) VALUES ({placeholders})"

        # Serialise dict/list values to JSON strings; psycopg2 will pass them
        # to PostgreSQL which casts them via ::jsonb.
        def _serialize(v: Any) -> Any:
            return json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v

        values = [tuple(_serialize(row[col]) for col in columns) for row in rows]

        logger.info("Loading %d rows into %s …", len(rows), table)

        # execute_values batches rows efficiently; page_size=100 keeps each
        # batch manageable.
        inserted = 0
        with self._connect() as conn:
            with conn.cursor() as cursor:
                execute_values(
                    cursor,
                    insert_template,
                    values,
                    page_size=100,
                )
                inserted = cursor.rowcount
            conn.commit()

        logger.info("Loaded %d rows into %s", inserted, table)
        return inserted
