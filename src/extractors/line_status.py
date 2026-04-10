"""
extractors/line_status.py — Fetch current status for every TfL line (or a
specific line mode such as "tube", "elizabeth-line", etc.).

TfL endpoint:  GET /Line/Mode/{modes}/Status
Docs reference: https://api.tfl.gov.uk/swagger/ui/index#!/Line/Line_StatusByMode
"""

import logging
from typing import Any

from tfl_client import TflClient

logger = logging.getLogger(__name__)

# Default to all modes that typically appear in portfolio demos.
# Extend this list as needed without touching any other file.
DEFAULT_MODES = "tube,elizabeth-line,overground,dlr"


def fetch_line_status(client: TflClient, modes: str = DEFAULT_MODES) -> list[dict[str, Any]]:
    """
    Return the raw JSON list of line status objects for *modes*.

    Each element in the returned list represents one TfL line with its
    current disruption / service status embedded as a nested list.
    """
    path = f"/Line/Mode/{modes}/Status"
    logger.info("Fetching line status for modes: %s", modes)

    data = client.get(path)

    if not isinstance(data, list):
        raise ValueError(f"Unexpected response shape from {path}: {type(data)}")

    logger.info("Received status for %d lines", len(data))
    return data
