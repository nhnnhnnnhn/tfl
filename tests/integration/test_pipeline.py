"""
End-to-end test on a real ClickHouse: DDL → loader → dbt build → marts.

Needs CLICKHOUSE_HOST and an admin user in CLICKHOUSE_USER / CLICKHOUSE_PASSWORD.
It creates and drops its own databases (it_raw, it_staging, it_marts); skipped when
CLICKHOUSE_HOST is not set.
"""

import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import clickhouse_connect
import pytest

from clickhouse_loader import ClickHouseLoader
from config import ClickHouseConfig
from transformers.arrivals import transform_arrivals
from transformers.line_status import transform_line_status

if not os.getenv("CLICKHOUSE_HOST"):
    pytest.skip("CLICKHOUSE_HOST is not set", allow_module_level=True)

REPO = Path(__file__).parents[2]
DATABASES = ("it_raw", "it_staging", "it_marts")
CONFIG = ClickHouseConfig(
    host=os.environ["CLICKHOUSE_HOST"],
    port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
    secure=False,
    user=os.getenv("CLICKHOUSE_USER", "default"),
    password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    database="it_raw",
)


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


# In July, 07:00 UTC is 08:00 in London (AM peak). 5 July 2026 is a Sunday.
WEDNESDAY = utc(2026, 7, 1, 7, 0)
SUNDAY = utc(2026, 7, 5, 7, 0)
LATE_EVENING = utc(2026, 7, 5, 23, 30)  # already Monday 00:30 in London


def dbt(*args):
    env = os.environ | {
        "DBT_PROFILES_DIR": str(REPO / "tfl_staging"),
        "DBT_TARGET": "dev",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_DEV_SCHEMA": "it",
        "CLICKHOUSE_RAW_DATABASE": "it_raw",
        "CLICKHOUSE_DBT_USER": CONFIG.user,
        "CLICKHOUSE_DBT_PASSWORD": CONFIG.password,
    }
    result = subprocess.run(
        ["dbt", *args], cwd=REPO / "tfl_staging", env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stdout[-6000:]


def line(line_id, name, *statuses):
    return {
        "id": line_id, "name": name, "modeName": "tube",
        "lineStatuses": [
            {"statusSeverity": code, "statusSeverityDescription": text, "reason": reason}
            for code, text, reason in statuses
        ],
    }


GOOD = (10, "Good Service", None)
CLOSED = (20, "Service Closed", "Overnight")
MINOR = (9, "Minor Delays", "Signal")
SEVERE = (6, "Severe Delays", "Train fault")


def train(ts, minutes, vehicle, line_id="victoria", platform="Northbound - Platform 3"):
    due = (ts + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "id": "same-id", "vehicleId": vehicle, "naptanId": "940GZZLUVIC",
        "stationName": "Victoria Underground Station", "lineId": line_id,
        "lineName": line_id.title(), "platformName": platform, "direction": "inbound",
        "timeToStation": minutes * 60, "expectedArrival": due,
    }


def load_status(loader, ts, *lines):
    loader.insert_rows("raw_tfl_line_status", transform_line_status(list(lines), ts))


def load_arrivals(loader, ts, *trains):
    loader.insert_rows("raw_tfl_arrivals", transform_arrivals(list(trains), "940GZZLUVIC", ts))


@pytest.fixture(scope="module")
def ch():
    client = clickhouse_connect.get_client(
        host=CONFIG.host, port=CONFIG.port, username=CONFIG.user, password=CONFIG.password
    )
    for db in DATABASES:
        client.command(f"DROP DATABASE IF EXISTS {db}")
    ddl = re.sub(r"--.*", "", (REPO / "sql/clickhouse_raw.sql").read_text())
    ddl = re.sub(r"\b(raw|staging|marts)(\.|;)", r"it_\1\2", ddl)
    # The fixtures have fixed dates; the TTL would delete them one day.
    ddl = re.sub(r"\nTTL [^;]*", "", ddl)
    for statement in filter(str.strip, ddl.split(";")):
        client.command(statement)

    with ClickHouseLoader(CONFIG) as loader:
        load_arrivals(loader, WEDNESDAY, *[train(WEDNESDAY, m, f"v{m}") for m in (2, 6, 10, 14)])
        load_arrivals(loader, SUNDAY, *[train(SUNDAY, m, f"v{m}") for m in (1, 2, 11, 12)])
        load_arrivals(loader, LATE_EVENING, *[train(LATE_EVENING, m, f"v{m}") for m in (5, 15)])
        victoria = ("victoria", "Victoria")
        central = ("central", "Central")
        # Overnight closure, good, minor + severe at once.
        load_status(
            loader, WEDNESDAY - timedelta(hours=5),
            line(*victoria, CLOSED), line(*central, CLOSED),
        )
        load_status(loader, WEDNESDAY, line(*victoria, GOOD), line(*central, GOOD))
        load_status(
            loader, WEDNESDAY + timedelta(minutes=15),
            line(*victoria, MINOR, SEVERE), line(*central, GOOD),
        )
        dbt("build")

        # A later run, plus a duplicate of the last one: both must be handled.
        later = WEDNESDAY + timedelta(minutes=30)
        for _ in range(2):
            load_status(loader, later, line(*victoria, GOOD), line(*central, GOOD))
        dbt("build")

    yield client
    for db in DATABASES:
        client.command(f"DROP DATABASE IF EXISTS {db}")


def rows(ch, sql):
    return ch.query(sql).result_rows


def test_headway_ignores_time_to_station(ch):
    assert rows(ch, """
        select toString(service_date), hour_of_day, period_type, day_of_week, headways_count,
               avg_headway_mins, expected_wait_mins
        from it_marts.mart_arrivals_by_line order by service_date
    """) == [
        ("2026-07-01", 8, "AM Peak", 3, 3, 4.0, 2.0),
        # Gaps 1, 9, 1: same line, uneven, so waits exceed half the average gap (1.8).
        ("2026-07-05", 8, "Weekend", 0, 3, 3.7, 3.8),
        ("2026-07-06", 0, "Off-Peak", 1, 1, 10.0, 5.0),
    ]


def test_consistency_separates_even_from_bunched(ch):
    assert rows(ch, """
        select toString(service_date), consistency_score, bunched_share, bunching_level
        from it_marts.mart_line_consistency order by service_date
    """) == [("2026-07-01", 100.0, 0.0, "Normal"), ("2026-07-05", 0.0, 0.667, "Severe")]


def test_reliability_excludes_overnight_closure(ch):
    assert rows(ch, """
        select line_id, operating_snapshots, disrupted_snapshots, severe_snapshots,
               reliability_score, worst_status_description, disruption_reasons
        from it_marts.mart_line_reliability order by line_id
    """) == [
        ("central", 3, 0, 0, 100.0, "Good Service", ""),
        ("victoria", 3, 1, 1, 66.7, "Severe Delays", "Signal | Train fault"),
    ]


def test_severe_delays_are_major_and_concurrent_statuses_are_kept(ch):
    assert rows(ch, """
        select status_severity, disruption_level, is_disrupted
        from it_marts.mart_line_disruptions where is_disrupted order by status_severity
    """) == [(6, "Major Disruption", True), (9, "Minor Disruption", True)]


def test_snapshot_records_the_change_back_to_good_service(ch):
    assert rows(ch, """
        select status_severity, dbt_valid_to is null
        from it_staging.snap_tfl_line_status where line_id = 'victoria' order by dbt_valid_from
    """) == [(6, False), (10, True)]


@pytest.mark.parametrize("join_use_nulls", [0, 1])
def test_station_without_status_is_unknown_for_any_reader(ch, join_use_nulls):
    # Victoria has Circle and District too, which have no status here.
    assert rows(ch, f"""
        select naptan_id, worst_disruption_level, any_line_disrupted, last_updated is null
        from it_marts.mart_station_disruption
        where naptan_id in ('940GZZLUVIC', '940GZZLUCYF') order by naptan_id
        settings join_use_nulls = {join_use_nulls}
    """) == [
        ("940GZZLUCYF", "Unknown", False, True),
        ("940GZZLUVIC", "Good Service", False, False),
    ]


def test_incoming_trains_count_down_from_now(ch):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    taken = now - timedelta(minutes=5)
    with ClickHouseLoader(CONFIG) as loader:
        load_arrivals(loader, taken, train(taken, 3, "gone"), train(taken, 15, "due"))
    dbt("run", "-s", "stg_tfl_arrivals")
    [(vehicle, minutes)] = rows(
        ch, "select vehicle_id, time_to_station_mins from it_marts.mart_incoming_trains"
    )
    assert vehicle == "due"
    assert 9 < minutes <= 10


def test_live_arrivals_show_only_the_newest_board(ch):
    now = datetime.now(timezone.utc).replace(microsecond=0)

    def board(age_secs, *due_mins):
        at = now - timedelta(seconds=age_secs)
        return [
            ["victoria", "940GZZLUVIC", at, "Northbound", now + timedelta(minutes=m), "000", at]
            for m in due_mins
        ]

    columns = ["line_id", "naptan_id", "predicted_at", "platform_name", "expected_arrival",
               "vehicle_id", "published_at"]
    newest = board(20, 2, 5, 11)
    # The older board has a train that has disappeared since; the newest one came twice.
    for batch in (board(60, 2, 5, 8, 11), newest, newest):
        ch.insert("it_raw.tfl_arrivals_stream", batch, column_names=columns)
    assert rows(ch, """
        select train_order, headway_secs from it_marts.mart_live_arrivals order by train_order
    """) == [(1, 0), (2, 180), (3, 360)]


def test_live_line_status_is_the_worst_of_the_newest_poll(ch):
    now = datetime.now(timezone.utc)
    ch.insert(
        "it_raw.tfl_line_status_stream",
        [
            ["victoria", 6, "Severe Delays", "Train fault", now - timedelta(minutes=2)],
            ["victoria", 10, "Good Service", "", now],
            ["victoria", 9, "Minor Delays", "Signal", now],
        ],
        column_names=["line_id", "status_severity", "status_severity_description", "reason",
                      "published_at"],
    )
    assert rows(ch, """
        select line_id, status_severity_description, disruption_level
        from it_marts.mart_live_line_status
    """) == [("victoria", "Minor Delays", "Minor Disruption")]
