"""
extractors/live_arrivals.py — Fetch arrival predictions for whole modes at once.

TfL endpoint:  GET /Mode/{mode}/Arrivals?count=-1

`count` is the number of predictions per stop; -1 returns all of them. Unlike the line status
endpoint, this one answers 404 to a list of modes, so there is one request per mode.
"""

import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from tfl_client import TflClient

logger = logging.getLogger(__name__)


def _fetch_mode(client: TflClient, mode: str) -> list[dict[str, Any]]:
    path = f"/Mode/{mode}/Arrivals"
    data = client.get(path, params={"count": -1})
    if not isinstance(data, list):
        raise ValueError(f"Unexpected response shape from {path}: {type(data)}")
    return data


def fetch_mode_arrivals(client: TflClient, modes: str) -> list[dict[str, Any]]:
    """
    Return the raw predictions for every station of the comma-separated *modes*.

    A mode that fails is logged and left out, so that it does not hold back the others.
    Raises only when all of them fail.
    """
    names = modes.split(",")
    predictions: list[dict[str, Any]] = []
    errors: list[Exception] = []
    with ThreadPoolExecutor(len(names)) as pool:
        futures = {mode: pool.submit(_fetch_mode, client, mode) for mode in names}
    for mode, future in futures.items():
        try:
            predictions += future.result()
        except Exception as exc:
            logger.error("Fetch failed [live arrivals, mode=%s]: %s", mode, exc)
            errors.append(exc)
    if len(errors) == len(names):
        raise errors[0]
    return predictions
