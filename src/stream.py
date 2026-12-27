"""
stream.py — Publish live TfL data to Kafka (`python src/main.py stream`).

TfL's API sits behind caches that keep a response for up to a minute and hold copies of
different ages. So the producer polls often, but publishes only what is new:

- `tfl-arrivals`: one message per (line, station) with all its predictions, sent only when
  TfL has recalculated them. A message replaces the previous one as a whole. Single trains
  cannot be tracked instead: DLR trains have no vehicle id, unidentified tube trains share
  the id "000", and a cancelled train just disappears.
- `tfl-line-status`: one message per line, the TfL object unchanged, every minute.

ClickHouse reads both topics itself; see sql/clickhouse_stream.sql.
"""

import json
import logging
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from confluent_kafka import Producer

from config import KafkaConfig
from extractors.line_status import fetch_line_status
from extractors.live_arrivals import fetch_mode_arrivals
from tfl_client import TflClient

logger = logging.getLogger(__name__)

ARRIVALS_TOPIC = "tfl-arrivals"
LINE_STATUS_TOPIC = "tfl-line-status"

LINE_STATUS_INTERVAL_SECS = 60
# Exit after this long without a successful poll: a restart is visible, a silent loop is not.
MAX_OUTAGE_SECS = 300
# Touched after each successful poll, for the liveness probe.
HEARTBEAT = Path("/tmp/tfl-stream-heartbeat")

# Bulky and unused: type names and TfL's internal timing.
_DROPPED_FIELDS = {"$type", "timing"}

Message = tuple[str, str]  # key, JSON value


class Publisher(Protocol):
    def publish(self, topic: str, messages: list[Message]) -> None: ...


class KafkaPublisher:
    """Sends a batch and returns once the broker has stored all of it."""

    def __init__(self, config: KafkaConfig) -> None:
        self._producer = Producer(config.client_settings())
        self._errors: list[str] = []

    def publish(self, topic: str, messages: list[Message]) -> None:
        self._errors.clear()
        for key, value in messages:
            self._producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
            self._producer.poll(0)
        unsent = self._producer.flush(30)
        if unsent or self._errors:
            self._producer.purge()
            raise RuntimeError(
                f"Kafka did not store {unsent + len(self._errors)} of {len(messages)} messages"
                f" for {topic}: {self._errors[0] if self._errors else 'timed out'}"
            )

    def _on_delivery(self, error: Any, _message: Any) -> None:
        if error is not None:
            self._errors.append(str(error))


class ArrivalBoards:
    """Turns a list of predictions into one message per (line, station) that has news.

    It does not care where the predictions come from, so a push feed can use it as well.
    """

    def __init__(self) -> None:
        self._published: dict[str, datetime] = {}

    def changed(self, predictions: list[dict[str, Any]]) -> dict[str, tuple[datetime, str]]:
        """Return {key: (calculated_at, JSON)} of the boards newer than those published."""
        boards: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for p in predictions:
            boards[f"{p.get('lineId')}|{p.get('naptanId')}"].append(p)

        news = {}
        for key, board in boards.items():
            # Parsed, not compared as text: TfL drops trailing zeros of the fraction.
            calculated_at = max(datetime.fromisoformat(p["timestamp"]) for p in board)
            # Older than published means that a cache has served an old copy.
            if key not in self._published or calculated_at > self._published[key]:
                value = {
                    "lineId": board[0].get("lineId"),
                    "naptanId": board[0].get("naptanId"),
                    "timestamp": calculated_at.isoformat(timespec="milliseconds"),
                    "predictions": [
                        {k: v for k, v in p.items() if k not in _DROPPED_FIELDS} for p in board
                    ],
                }
                news[key] = (calculated_at, json.dumps(value, ensure_ascii=False))
        return news

    def mark_published(self, news: dict[str, tuple[datetime, str]]) -> None:
        self._published.update({key: calculated_at for key, (calculated_at, _) in news.items()})


def publish_arrivals(
    publisher: Publisher, boards: ArrivalBoards, predictions: list[dict[str, Any]]
) -> int:
    news = boards.changed(predictions)
    if news:
        publisher.publish(ARRIVALS_TOPIC, [(key, value) for key, (_, value) in news.items()])
        boards.mark_published(news)  # only now: a failed batch must be sent again
    return len(news)


def publish_line_status(publisher: Publisher, lines: list[dict[str, Any]]) -> int:
    publisher.publish(
        LINE_STATUS_TOPIC, [(line["id"], json.dumps(line, ensure_ascii=False)) for line in lines]
    )
    return len(lines)


def run_stream(
    client: TflClient, publisher: Publisher, modes: str, interval_secs: float
) -> None:
    """Poll and publish until the process is stopped or TfL or Kafka stays unreachable."""
    boards = ArrivalBoards()
    last_success = time.monotonic()
    next_line_status = 0.0

    while True:
        started = time.monotonic()
        try:
            predictions = fetch_mode_arrivals(client, modes)
            sent = publish_arrivals(publisher, boards, predictions)
            logger.info("Arrivals: %d predictions, %d boards published", len(predictions), sent)

            if started >= next_line_status:
                publish_line_status(publisher, fetch_line_status(client, modes))
                next_line_status = started + LINE_STATUS_INTERVAL_SECS

            last_success = time.monotonic()
            HEARTBEAT.touch()
        except Exception as exc:
            outage = time.monotonic() - last_success
            logger.error("Poll failed, %.0f s since the last success: %s", outage, exc)
            if outage > MAX_OUTAGE_SECS:
                raise

        time.sleep(max(0.0, interval_secs - (time.monotonic() - started)))
