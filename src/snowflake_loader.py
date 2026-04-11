"""
snowflake_loader.py — Generic Snowflake loader for inserting rows into
any table in the RAW schema.

Key design decisions:
- Uses context managers (with conn, with cursor) so connections are always
  closed even if an exception is raised mid-load.
- Uses %s positional placeholders (pyformat) with executemany for bulk inserts;
  this is the recommended approach per the Snowflake Python connector docs and
  avoids building dynamic SQL strings with user-controlled data.
- Column order is derived from the keys of the first row dict so callers
  never need to maintain a separate column list.
- Logs exact row counts so anomalies (e.g. zero rows) are visible immediately.
"""

import json
import logging
from typing import Any

import snowflake.connector

from config import SnowflakeConfig

logger = logging.getLogger(__name__)


class SnowflakeLoader:
    """Load a list of flat row dicts into a Snowflake table."""

    def __init__(self, config: SnowflakeConfig) -> None:
        self._config = config

    def _connect(self) -> snowflake.connector.SnowflakeConnection:
        cfg = self._config
        return snowflake.connector.connect(
            account=cfg.account,
            user=cfg.user,
            password=cfg.password,
            warehouse=cfg.warehouse,
            database=cfg.database,
            schema=cfg.schema,
            role=cfg.role,
            # Short login timeout so bad credentials fail fast.
            login_timeout=30,
        )

    def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> int:
        """
        Insert *rows* into *table* (fully-qualified or schema-relative).

        Returns the number of rows successfully inserted.
        Raises on any Snowflake or network error so the caller can handle it.
        """
        if not rows:
            logger.warning("insert_rows called with empty list for table '%s' — skipping.", table)
            return 0

        columns = list(rows[0].keys())
        first = rows[0]

        # Snowflake VARIANT columns require PARSE_JSON() when binding via %s.
        # Detect dict/list values in the first row to build the right placeholder.
        placeholders = [
            "PARSE_JSON(%s)" if isinstance(first[col], (dict, list)) else "%s"
            for col in columns
        ]
        col_list = ", ".join(columns)
        # Use SELECT instead of VALUES so PARSE_JSON() is allowed —
        # Snowflake permits function calls in SELECT but not in VALUES literals.
        sql = f"INSERT INTO {table} ({col_list}) SELECT {', '.join(placeholders)}"

        # Build list-of-tuples; serialise dict/list values to JSON strings so
        # PARSE_JSON() receives valid input.
        def _serialize(v: Any) -> Any:
            return json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v

        values = [tuple(_serialize(row[col]) for col in columns) for row in rows]

        logger.info("Loading %d rows into %s …", len(rows), table)

        # Batch rows using INSERT…SELECT with UNION ALL so the warehouse
        # processes fewer statements.  Chunk size 100 keeps SQL well under
        # Snowflake's ~1 MB statement-size limit.
        row_template = f"SELECT {', '.join(placeholders)}"
        chunk_size = 100
        inserted = 0

        with self._connect() as conn:
            with conn.cursor() as cursor:
                for i in range(0, len(values), chunk_size):
                    chunk = values[i : i + chunk_size]
                    batch_sql = (
                        f"INSERT INTO {table} ({col_list}) "
                        + " UNION ALL ".join([row_template] * len(chunk))
                    )
                    flat_params = [v for row_values in chunk for v in row_values]
                    cursor.execute(batch_sql, flat_params)
                    inserted += cursor.rowcount

        logger.info("Loaded %d rows into %s", inserted, table)
        return inserted
