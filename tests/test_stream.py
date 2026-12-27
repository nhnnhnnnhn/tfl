"""Unit tests for the Kafka producer. No network, no broker."""

import json

import httpx
import pytest

from config import TflConfig
from extractors.live_arrivals import fetch_mode_arrivals
from stream import ARRIVALS_TOPIC, ArrivalBoards, publish_arrivals
from tfl_client import TflApiError, TflClient


class FakePublisher:
    def __init__(self):
        self.sent, self.fail = [], False

    def publish(self, topic, messages):
        if self.fail:
            raise RuntimeError("broker down")
        self.sent += [(topic, key, json.loads(value)) for key, value in messages]


def prediction(second, station="A", **fields):
    return {
        "lineId": "victoria", "naptanId": station, "vehicleId": "000",
        "timestamp": f"2026-07-01T07:00:{second:02}.1234567Z", "timing": {}, **fields,
    }


def test_a_board_is_sent_whole_and_only_when_recalculated():
    publisher, boards = FakePublisher(), ArrivalBoards()
    # Two trains with the same unknown vehicle id must both survive.
    first = [prediction(10, platformName="N"), prediction(10, platformName="S")]
    assert publish_arrivals(publisher, boards, first) == 1
    assert publish_arrivals(publisher, boards, first) == 0

    topic, key, value = publisher.sent[0]
    assert (topic, key) == (ARRIVALS_TOPIC, "victoria|A")
    assert [p["platformName"] for p in value["predictions"]] == ["N", "S"]
    assert "timing" not in value["predictions"][0]


def test_an_older_copy_from_a_cache_is_ignored():
    publisher, boards = FakePublisher(), ArrivalBoards()
    publish_arrivals(publisher, boards, [prediction(30)])
    assert publish_arrivals(publisher, boards, [prediction(10), prediction(10, "B")]) == 1
    assert [key for _, key, _ in publisher.sent] == ["victoria|A", "victoria|B"]


def test_a_failed_batch_is_sent_again():
    publisher, boards = FakePublisher(), ArrivalBoards()
    publisher.fail = True
    with pytest.raises(RuntimeError):
        publish_arrivals(publisher, boards, [prediction(10)])
    publisher.fail = False
    assert publish_arrivals(publisher, boards, [prediction(10)]) == 1


def client_with(broken: set[str]) -> TflClient:
    def handler(request: httpx.Request) -> httpx.Response:
        mode = request.url.path.split("/")[2]
        # Like TfL: a list of modes is not a mode.
        if mode in broken or "," in mode:
            return httpx.Response(404)
        assert request.url.params["count"] == "-1"
        return httpx.Response(200, json=[{"modeName": mode}])

    return TflClient(TflConfig("key"), transport=httpx.MockTransport(handler), backoff_secs=0)


def test_modes_are_fetched_one_by_one():
    with client_with(set()) as client:
        assert [p["modeName"] for p in fetch_mode_arrivals(client, "tube,dlr")] == ["tube", "dlr"]


def test_one_broken_mode_does_not_stop_the_others():
    with client_with({"dlr"}) as client:
        assert fetch_mode_arrivals(client, "tube,dlr") == [{"modeName": "tube"}]
    with client_with({"tube", "dlr"}) as client, pytest.raises(TflApiError):
        fetch_mode_arrivals(client, "tube,dlr")


def test_fractions_of_a_second_are_compared_as_time():
    # As text, "...22Z" sorts after "...22.4Z".
    publisher, boards = FakePublisher(), ArrivalBoards()
    for stamp in ("2026-12-27T16:07:22Z", "2026-12-27T16:07:22.4Z"):
        board = [prediction(0) | {"timestamp": stamp}]
        assert publish_arrivals(publisher, boards, board) == 1
