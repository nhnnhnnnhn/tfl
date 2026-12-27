"""
main.py — CLI entrypoint for the TfL ingestion service.

Usage:
    python src/main.py line-status
    python src/main.py arrivals --stop 940GZZLUOXC
    python src/main.py arrivals --stop 940GZZLUOXC --stop 490000173RA

Add more sub-commands here as you add new extractors — the pattern is always:
  1. fetch raw JSON via an extractor
  2. normalise to rows via a transformer
  3. load into ClickHouse via the loader

Exit code is 1 when any part of a pipeline fails, so Airflow retries and alerts.
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timezone

# Ensure src/ is on the path when running as `python src/main.py`
sys.path.insert(0, os.path.dirname(__file__))

from clickhouse_loader import ClickHouseLoader
from config import configure_logging, load_clickhouse_config, load_tfl_config
from extractors.arrivals import fetch_arrivals
from extractors.line_status import fetch_line_status
from tfl_client import TflClient
from transformers.arrivals import transform_arrivals
from transformers.line_status import transform_line_status

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Individual pipeline functions — one per dataset
# ---------------------------------------------------------------------------

def run_line_status(client: TflClient, loader: ClickHouseLoader, modes: str) -> None:
    """Full pipeline for line status."""
    logger.info("=== Pipeline: line-status (modes=%s) ===", modes)
    raw = fetch_line_status(client, modes=modes)
    rows = transform_line_status(raw)
    loader.insert_rows("raw_tfl_line_status", rows)


def run_arrivals(client: TflClient, loader: ClickHouseLoader, stop_ids: list[str]) -> None:
    """
    Full pipeline for arrivals.

    All stops share one ingestion_timestamp and one INSERT, so a run is a single
    snapshot. A failing stop does not discard the others: their rows are loaded
    first, then the run fails.
    """
    ingestion_timestamp = datetime.now(timezone.utc)
    rows: list[dict] = []
    failed: list[str] = []

    for stop_id in stop_ids:
        logger.info("=== Pipeline: arrivals (stop=%s) ===", stop_id)
        try:
            raw = fetch_arrivals(client, stop_point_id=stop_id)
            rows.extend(transform_arrivals(raw, stop_id, ingestion_timestamp))
        except Exception as exc:
            logger.error("Fetch failed [arrivals, stop=%s]: %s", stop_id, exc)
            failed.append(stop_id)

    loader.insert_rows("raw_tfl_arrivals", rows)

    if failed:
        raise RuntimeError(f"{len(failed)} of {len(stop_ids)} stops failed: {', '.join(failed)}")


# ---------------------------------------------------------------------------
# CLI wiring
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tfl-ingest",
        description="Fetch TfL data and load into the ClickHouse raw database.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # line-status sub-command
    ls_parser = subparsers.add_parser("line-status", help="Ingest line status for all modes.")
    ls_parser.add_argument(
        "--modes",
        default="tube,elizabeth-line,overground,dlr",
        help="Comma-separated TfL line modes (default: tube,elizabeth-line,overground,dlr)",
    )

    # arrivals sub-command
    arr_parser = subparsers.add_parser(
        "arrivals", help="Ingest live arrivals for one or more stops."
    )
    arr_parser.add_argument(
        "--stop",
        dest="stops",
        action="append",
        required=True,
        metavar="STOP_POINT_ID",
        help="NaPTAN stop point ID (repeat for multiple stops).",
    )

    return parser


def main() -> None:
    configure_logging()
    parser = build_parser()
    args = parser.parse_args()

    # Load config — fails with a clear message if any env var is missing.
    tfl_cfg = load_tfl_config()
    ch_cfg = load_clickhouse_config()

    try:
        with TflClient(tfl_cfg) as client, ClickHouseLoader(ch_cfg) as loader:
            if args.command == "line-status":
                run_line_status(client, loader, modes=args.modes)
            elif args.command == "arrivals":
                run_arrivals(client, loader, stop_ids=args.stops)
    except Exception as exc:
        logger.error("Pipeline failed [%s]: %s", args.command, exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
