"""Unit tests for the ingestion service. No network, no database."""

import csv
import logging
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

import main
from config import TflConfig
from stops import ARRIVAL_STOPS
from tfl_client import TflApiError, TflClient
from transformers.arrivals import transform_arrivals
from transformers.line_status import transform_line_status

REPO = Path(__file__).parent.parent
KEY = "SECRET-KEY"


class FakeLoader:
    def __init__(self):
        self.calls = []

    def insert_rows(self, table, rows):
        self.calls.append((table, rows))
        return len(rows)


def make_client(handler):
    return TflClient(TflConfig(KEY), transport=httpx.MockTransport(handler), backoff_secs=0)


def test_stop_ids_match_their_station_names():
    with (REPO / "tfl_staging/seeds/stations.csv").open(encoding="utf-8") as fh:
        names = {row["naptan_id"]: row["station_name"] for row in csv.DictReader(fh)}
    assert {stop: names.get(stop) for stop in ARRIVAL_STOPS} == ARRIVAL_STOPS


def test_failed_stop_fails_the_run_after_loading_the_others():
    def handler(request):
        if "BAD" in request.url.path:
            return httpx.Response(404)
        return httpx.Response(200, json=[{"id": "1", "expectedArrival": "2026-07-01T07:20:00Z"}])

    loader = FakeLoader()
    with make_client(handler) as client, pytest.raises(RuntimeError, match="1 of 3 stops .*BAD"):
        main.run_arrivals(client, loader, ["A", "BAD", "B"])

    [(table, rows)] = loader.calls
    assert table == "raw_tfl_arrivals"
    assert [row["naptan_id"] for row in rows] == ["A", "B"]
    assert len({row["ingestion_timestamp"] for row in rows}) == 1


@pytest.mark.parametrize("status, attempts", [(500, 4), (429, 4), (401, 1)])
def test_only_transient_errors_are_retried(status, attempts):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(status)

    with make_client(handler) as client, pytest.raises(TflApiError):
        client.get("/x")
    assert len(calls) == attempts


def test_app_key_is_sent_but_never_logged(caplog):
    seen = []

    def handler(request):
        seen.append(request.url.params["app_key"])
        return httpx.Response(200 if request.url.path == "/ok" else 500, json=[])

    # Same effect as LOG_LEVEL=DEBUG; httpx keeps its own stricter level.
    caplog.set_level(logging.DEBUG)
    with make_client(handler) as client:
        client.get("/ok")
        try:
            client.get("/bad")
        except TflApiError:
            logging.getLogger("test").exception("failed")
    assert seen[0] == KEY
    assert "failed" in caplog.text
    assert KEY not in caplog.text


def test_transform_arrivals():
    ts = datetime(2026, 7, 1, 7, 0, tzinfo=timezone.utc)
    raw = [{"id": "1", "expectedArrival": "2026-07-01T07:20:00Z"}, {"id": "2"}]
    first, second = transform_arrivals(raw, "STOP", ts)
    assert first["expected_arrival"] == datetime(2026, 7, 1, 7, 20, tzinfo=timezone.utc)
    assert second["expected_arrival"] is None
    assert first["naptan_id"] == "STOP"
    assert first["raw_payload"] is raw[0]


def test_transform_line_status_keeps_every_concurrent_status():
    statuses = [{"statusSeverity": 9}, {"statusSeverity": 5}]
    raw = [{"id": "central", "lineStatuses": statuses}, {"id": "dlr", "lineStatuses": []}]
    rows = transform_line_status(raw)
    assert [(r["line_id"], r["status_severity"]) for r in rows] == [
        ("central", 9), ("central", 5), ("dlr", None),
    ]
