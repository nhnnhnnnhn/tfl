"""
extractors/arrivals.py — Fetch live arrival predictions for a stop point.

TfL endpoint:  GET /StopPoint/{id}/Arrivals
Docs reference: https://api.tfl.gov.uk/swagger/ui/index#!/StopPoint/StopPoint_Arrivals

A stop point ID looks like "940GZZLUOXC" (Oxford Circus, London Underground).
You can look up IDs at: https://api.tfl.gov.uk/StopPoint/Search/{query}
"""

import logging
from typing import Any

from tfl_client import TflClient

logger = logging.getLogger(__name__)


def fetch_arrivals(client: TflClient, stop_point_id: str) -> list[dict[str, Any]]:
    """
    Return the raw JSON list of arrival predictions for *stop_point_id*.

    Returns an empty list if there are no current predictions (valid state
    for quiet hours or closed stations).
    """
    path = f"/StopPoint/{stop_point_id}/Arrivals"
    logger.info("Fetching arrivals for stop: %s", stop_point_id)

    data = client.get(path)

    if not isinstance(data, list):
        raise ValueError(f"Unexpected response shape from {path}: {type(data)}")

    logger.info("Received %d arrival predictions for %s", len(data), stop_point_id)
    return data
