#!/usr/bin/env python
"""
scripts/fetch_stations.py — Fetch TfL stop-point metadata and write it to
tfl_staging/seeds/stations.csv for use as a dbt seed.

Run from the repo root:
    python scripts/fetch_stations.py

The script pages through /StopPoint/Mode/{modes} until all stops are
collected, de-duplicates by naptanId (a hub station appears in multiple mode
responses), then flattens each stop into a CSV row.

Output:
    tfl_staging/seeds/stations.csv   (committed to git, loaded by `dbt seed`)
"""

import csv
import logging
import sys
from pathlib import Path
from typing import Any

# Allow importing from src/ without installing the package.
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from config import load_tfl_config    # noqa: E402 (needs sys.path tweak above)
from tfl_client import TflClient      # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

MODES = ["tube", "elizabeth-line", "overground", "dlr"]

OUTPUT_PATH = (
    Path(__file__).parent.parent / "tfl_staging" / "seeds" / "stations.csv"
)

# Station-type stops only — excludes individual bus stops, entrances, etc.
INCLUDED_STOP_TYPES = {
    "NaptanMetroStation",   # Tube / Elizabeth line / DLR
    "NaptanRailStation",    # Overground / National Rail
}

CSV_COLUMNS = [
    "naptan_id",
    "hub_naptan_code",
    "station_name",
    "stop_type",
    "latitude",
    "longitude",
    "fare_zone",
    "borough",
    "wifi",
    "modes",
    "lines",
]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_prop(props: list[dict[str, Any]], key: str) -> str:
    """Pull a value from TfL's additionalProperties list by key name."""
    for p in props:
        if p.get("key") == key:
            return p.get("value", "") or ""
    return ""


def _clean_name(raw: str) -> str:
    """Strip TfL's verbose suffixes to get a plain station name."""
    for suffix in (
        " Underground Station",
        " Rail Station",
        " DLR Station",
        " Elizabeth line Station",
        " Overground Station",
        " (London)",
    ):
        raw = raw.replace(suffix, "")
    return raw.strip()


def _transform(sp: dict[str, Any]) -> dict[str, Any]:
    """Flatten a StopPoint response object into a CSV-ready dict."""
    props = sp.get("additionalProperties", [])

    modes = ", ".join(sorted({m for m in sp.get("modes", [])}))
    lines = ", ".join(
        sorted({ln["name"] for ln in sp.get("lines", []) if ln.get("name")})
    )

    return {
        "naptan_id":       sp.get("naptanId", ""),
        "hub_naptan_code": sp.get("hubNaptanCode", ""),
        "station_name":    _clean_name(sp.get("commonName", "")),
        "stop_type":       sp.get("stopType", ""),
        "latitude":        sp.get("lat", ""),
        "longitude":       sp.get("lon", ""),
        "fare_zone":       _get_prop(props, "Zone"),
        "borough":         _get_prop(props, "Borough"),
        "wifi":            _get_prop(props, "WiFi"),
        "modes":           modes,
        "lines":           lines,
    }


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------

def fetch_stops(client: TflClient) -> dict[str, dict[str, Any]]:
    """
    Page through /StopPoint/Mode/{modes} and return a dict of
    naptanId → raw stop-point object.

    TfL returns up to 100 stops per page; we keep fetching until the
    cumulative count reaches the total the API advertises.
    """
    modes_str = ",".join(MODES)
    stops: dict[str, dict[str, Any]] = {}
    page = 1

    while True:
        logger.info("Fetching page %d …", page)
        data: dict[str, Any] = client.get(
            f"/StopPoint/Mode/{modes_str}",
            params={"page": page},
        )

        batch: list[dict] = data.get("stopPoints", [])
        total: int = data.get("total", 0)
        page_size: int = data.get("pageSize", len(batch)) or 1

        logger.info(
            "  Page %d: %d stops (running total %d / %d)",
            page, len(batch), len(stops) + len(batch), total,
        )

        for sp in batch:
            nid = sp.get("naptanId", "")
            stop_type = sp.get("stopType", "")
            if nid and stop_type in INCLUDED_STOP_TYPES:
                # Merge: keep the record with the most lines if seen before.
                if nid not in stops or len(sp.get("lines", [])) > len(stops[nid].get("lines", [])):
                    stops[nid] = sp

        if not batch or (page * page_size) >= total:
            break
        page += 1

    return stops


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    config = load_tfl_config()

    logger.info("Fetching stop points for modes: %s", ", ".join(MODES))
    with TflClient(config) as client:
        raw_stops = fetch_stops(client)

    logger.info("Unique station stops collected: %d", len(raw_stops))

    rows = sorted(
        (_transform(sp) for sp in raw_stops.values()),
        key=lambda r: r["station_name"],
    )

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_PATH.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    logger.info("Written %d rows → %s", len(rows), OUTPUT_PATH)


if __name__ == "__main__":
    main()
