"""
extractors/live_arrivals.py — Fetch arrival predictions for whole modes at once.

TfL endpoint:  GET /Mode/{modes}/Arrivals?count=-1

`count` is the number of predictions per stop; -1 returns all of them.
"""

from typing import Any

from tfl_client import TflClient


def fetch_mode_arrivals(client: TflClient, modes: str) -> list[dict[str, Any]]:
    """Return the raw JSON list of predictions for every station of *modes*."""
    path = f"/Mode/{modes}/Arrivals"
    data = client.get(path, params={"count": -1})
    if not isinstance(data, list):
        raise ValueError(f"Unexpected response shape from {path}: {type(data)}")
    return data
