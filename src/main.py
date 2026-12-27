"""
main.py — CLI entrypoint for the TfL ingestion service.

Usage:
    python src/main.py line-status
    python src/main.py arrivals                      # the stops in stops.py
    python src/main.py setup-stream                  # ClickHouse side of the Kafka feed
    python src/main.py stream                        # runs until stopped
    python src/main.py arrivals --stop 940GZZLUOXC --stop 940GZZLUKSX

Add more sub-commands here as you add new extractors — the pattern is always:
  1. fetch raw JSON via an extractor
  2. normalise to rows via a transformer
  3. load into ClickHouse via the loader

Exit code is 1 when any part of a pipeline fails, so Airflow retries and alerts.
"""

import argparse
import logging
import os
import signal
import sys
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

# Ensure src/ is on the path when running as `python src/main.py`
sys.path.insert(0, os.path.dirname(__file__))

from clickhouse_loader import ClickHouseLoader
from config import (
    ClickHouseConfig,
    KafkaConfig,
    configure_logging,
    load_clickhouse_config,
    load_kafka_config,
    load_tfl_config,
)
from extractors.arrivals import fetch_arrivals
from extractors.line_status import DEFAULT_MODES, fetch_line_status
from notifications import notify_failure
from stops import ARRIVAL_STOPS
from tfl_client import TflClient
from transformers.arrivals import transform_arrivals
from transformers.line_status import transform_line_status

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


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


def run_setup_stream(ch_cfg: ClickHouseConfig, kafka_cfg: KafkaConfig) -> None:
    """Create the raw tables, then the Kafka consumers. Changes nothing that exists."""
    # Connect to `default`: on a new server, `raw` does not exist yet.
    with ClickHouseLoader(replace(ch_cfg, database="default")) as loader:
        loader.run_sql_file(SQL_DIR / "clickhouse_raw.sql")
        loader.run_sql_file(
            SQL_DIR / "clickhouse_stream.sql",
            {
                "brokers": kafka_cfg.bootstrap_servers,
                "security_protocol": kafka_cfg.security_protocol,
                "username": kafka_cfg.username,
                "password": kafka_cfg.password,
            },
        )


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
        default=DEFAULT_MODES,
        help=f"Comma-separated TfL line modes (default: {DEFAULT_MODES})",
    )

    # arrivals sub-command
    arr_parser = subparsers.add_parser(
        "arrivals", help="Ingest live arrivals for the stops in stops.py, or for --stop."
    )
    arr_parser.add_argument(
        "--stop",
        dest="stops",
        action="append",
        metavar="STOP_POINT_ID",
        help="NaPTAN stop point ID (repeat for multiple stops).",
    )

    # stream sub-command
    st_parser = subparsers.add_parser(
        "stream", help="Publish live arrivals and line status to Kafka until stopped."
    )
    st_parser.add_argument("--modes", default=DEFAULT_MODES)
    st_parser.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("STREAM_INTERVAL_SECS") or 15),
        help="Seconds between polls (default: STREAM_INTERVAL_SECS or 15).",
    )

    subparsers.add_parser(
        "setup-stream", help="Create the ClickHouse tables and views that read from Kafka."
    )

    # notify-failure sub-command: the last task of each DAG
    nf_parser = subparsers.add_parser("notify-failure", help="Report a failed DAG run.")
    nf_parser.add_argument("--dag", required=True)
    nf_parser.add_argument("--run", required=True)

    return parser


def main() -> None:
    configure_logging()
    args = build_parser().parse_args()

    if args.command == "notify-failure":
        notify_failure(args.dag, args.run)
        sys.exit(1)  # the run did fail, and this task decides its state

    # Config loaders fail with a clear message if any env var is missing.
    try:
        if args.command == "setup-stream":
            run_setup_stream(load_clickhouse_config(), load_kafka_config())
        elif args.command == "stream":
            # Imported here: only this command needs the Kafka client.
            from stream import KafkaPublisher, run_stream

            # As PID 1 in a container, Python ignores SIGTERM unless it has a handler.
            signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
            with TflClient(load_tfl_config()) as client:
                run_stream(
                    client, KafkaPublisher(load_kafka_config()), args.modes, args.interval
                )
        else:
            with (
                TflClient(load_tfl_config()) as client,
                ClickHouseLoader(load_clickhouse_config()) as loader,
            ):
                if args.command == "line-status":
                    run_line_status(client, loader, modes=args.modes)
                elif args.command == "arrivals":
                    run_arrivals(client, loader, stop_ids=args.stops or list(ARRIVAL_STOPS))
    except Exception as exc:
        logger.error("Pipeline failed [%s]: %s", args.command, exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
