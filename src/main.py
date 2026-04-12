"""
main.py — CLI entrypoint for the TfL ingestion service.

Usage:
    python src/main.py line-status
    python src/main.py arrivals --stop 940GZZLUOXC
    python src/main.py arrivals --stop 940GZZLUOXC --stop 490000173RA

Add more sub-commands here as you add new extractors — the pattern is always:
  1. fetch raw JSON via an extractor
  2. normalise to rows via a transformer
  3. load into PostgreSQL via the loader
"""

import argparse
import logging
import os
import sys

# Ensure src/ is on the path when running as `python src/main.py`
sys.path.insert(0, os.path.dirname(__file__))

from config import configure_logging, load_postgres_config, load_tfl_config
from extractors.arrivals import fetch_arrivals
from extractors.line_status import fetch_line_status
from postgres_loader import PostgresLoader
from tfl_client import TflClient
from transformers.arrivals import transform_arrivals
from transformers.line_status import transform_line_status

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Individual pipeline functions — one per dataset
# ---------------------------------------------------------------------------

def run_line_status(client: TflClient, loader: PostgresLoader, modes: str) -> None:
    """Full pipeline for line status."""
    logger.info("=== Pipeline: line-status (modes=%s) ===", modes)
    try:
        raw = fetch_line_status(client, modes=modes)
        rows = transform_line_status(raw)
        loader.insert_rows("raw.raw_tfl_line_status", rows)
    except Exception as exc:
        logger.error("Pipeline failed [line-status]: %s", exc, exc_info=True)
        sys.exit(1)


def run_arrivals(client: TflClient, loader: PostgresLoader, stop_ids: list[str]) -> None:
    """Full pipeline for arrivals — iterates over each stop point."""
    for stop_id in stop_ids:
        logger.info("=== Pipeline: arrivals (stop=%s) ===", stop_id)
        try:
            raw = fetch_arrivals(client, stop_point_id=stop_id)
            rows = transform_arrivals(raw, stop_point_id=stop_id)
            loader.insert_rows("raw.raw_tfl_arrivals", rows)
        except Exception as exc:
            # Log and continue so one bad stop doesn't abort all others.
            logger.error("Pipeline failed [arrivals, stop=%s]: %s", stop_id, exc, exc_info=True)


# ---------------------------------------------------------------------------
# CLI wiring
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tfl-ingest",
        description="Fetch TfL data and load into PostgreSQL raw schema.",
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

    # Load config — exits with a clear message if any env var is missing.
    tfl_cfg = load_tfl_config()
    pg_cfg = load_postgres_config()

    with TflClient(tfl_cfg) as client:
        loader = PostgresLoader(pg_cfg)

        if args.command == "line-status":
            run_line_status(client, loader, modes=args.modes)

        elif args.command == "arrivals":
            run_arrivals(client, loader, stop_ids=args.stops)


if __name__ == "__main__":
    main()
