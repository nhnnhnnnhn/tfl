"""
transformers/arrivals.py — Flatten raw TfL arrivals JSON into rows
suitable for INSERT into raw_tfl_arrivals.

Raw TfL shape (simplified, one element per prediction):
[
  {
    "id": "1234567890",
    "vehicleId": "123",
    "naptanId": "940GZZLUOXC",
    "stationName": "Oxford Circus Underground Station",
    "lineId": "central",
    "lineName": "Central",
    "platformName": "Westbound - Platform 2",
    "direction": "outbound",
    "destinationName": "Ealing Broadway",
    "timeToStation": 120,
    "currentLocation": "At Kings Cross St. Pancras",
    "towards": "Ealing Broadway",
    "expectedArrival": "2024-01-01T12:34:56Z",
    ...
  }
]

One API call returns many predictions so each element becomes one row.
"""

import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)


def _parse_utc(value: str | None) -> datetime | None:
    """Parse TfL's ISO-8601 timestamps, e.g. "2024-01-01T12:34:56Z"."""
    return datetime.fromisoformat(value) if value else None


def transform_arrivals(
    raw: list[dict[str, Any]],
    stop_point_id: str,
    ingestion_timestamp: datetime | None = None,
) -> list[dict[str, Any]]:
    """
    Convert *raw* arrivals API response to a list of flat row dicts.

    Each dict maps directly to a column in raw_tfl_arrivals.
    """
    ts = ingestion_timestamp or datetime.now(timezone.utc)
    rows: list[dict[str, Any]] = []

    for prediction in raw:
        rows.append(
            {
                "prediction_id": prediction.get("id"),
                "vehicle_id": prediction.get("vehicleId"),
                "naptan_id": prediction.get("naptanId", stop_point_id),
                "station_name": prediction.get("stationName"),
                "line_id": prediction.get("lineId"),
                "line_name": prediction.get("lineName"),
                "platform_name": prediction.get("platformName"),
                "direction": prediction.get("direction"),
                "destination_name": prediction.get("destinationName"),
                "time_to_station_secs": prediction.get("timeToStation"),
                "current_location": prediction.get("currentLocation"),
                "towards": prediction.get("towards"),
                "expected_arrival": _parse_utc(prediction.get("expectedArrival")),
                "raw_payload": prediction,  # dict; the loader serialises it
                "source_endpoint": f"/StopPoint/{stop_point_id}/Arrivals",
                "ingestion_timestamp": ts,
                "load_date": ts.date(),
            }
        )

    logger.info(
        "Transformed %d arrival rows for stop %s", len(rows), stop_point_id
    )
    return rows
