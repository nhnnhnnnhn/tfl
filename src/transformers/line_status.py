"""
transformers/line_status.py — Flatten raw TfL line status JSON into rows
suitable for INSERT into raw_tfl_line_status.

Raw TfL shape (simplified):
[
  {
    "id": "bakerloo",
    "name": "Bakerloo",
    "modeName": "tube",
    "lineStatuses": [
      {
        "statusSeverity": 10,
        "statusSeverityDescription": "Good Service",
        "reason": null,
        "disruption": null
      }
    ]
  },
  ...
]

We produce one row per (line × status) because a line can have multiple
concurrent disruptions — e.g. part-closure + delays on the same line.
"""

import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)


def transform_line_status(
    raw: list[dict[str, Any]],
    ingestion_timestamp: datetime | None = None,
) -> list[dict[str, Any]]:
    """
    Convert *raw* API response to a list of flat row dicts.

    Each dict maps directly to a column in raw_tfl_line_status.
    """
    ts = ingestion_timestamp or datetime.now(timezone.utc)
    rows: list[dict[str, Any]] = []

    for line in raw:
        line_id = line.get("id", "")
        line_name = line.get("name", "")
        mode_name = line.get("modeName", "")

        statuses: list[dict[str, Any]] = line.get("lineStatuses", [])

        # Guard: a line with no statuses still deserves a row so we don't lose
        # data silently.
        if not statuses:
            statuses = [{}]

        for status in statuses:
            rows.append(
                {
                    "line_id": line_id,
                    "line_name": line_name,
                    "mode_name": mode_name,
                    "status_severity": status.get("statusSeverity"),
                    "status_severity_description": status.get("statusSeverityDescription"),
                    "reason": status.get("reason"),            # null when no disruption
                    "raw_payload": line,                        # pass dict; loader wraps with PARSE_JSON for VARIANT column
                    "source_endpoint": f"/Line/Mode/*/Status",
                    "ingestion_timestamp": ts,
                    "load_date": ts.date(),
                }
            )

    logger.info("Transformed %d line-status rows from %d lines", len(rows), len(raw))
    return rows
