"""
dags/tfl_dag.py — TfL data pipeline, split into two DAGs:

  tfl_ingest   — runs every 15 minutes: fetch TfL API → INSERT into RAW tables
                 + incrementally merge both staging tables.
                 mart_incoming_trains, mart_current_line_status, and
                 mart_station_disruption are views on the staging tables so
                 they stay fresh automatically after each ingest.

  tfl_transform — runs hourly: incrementally rebuild the 5 historical mart
                  tables, then run schema tests scoped to marts only.

Cost rationale: Python INSERTs and the staging merges are near-zero credit.
All expensive CTAS work happens once per hour, not 4× per hour.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

# src/ is bind-mounted at /opt/airflow/src inside the container.
sys.path.insert(0, "/opt/airflow/src")
from notifications import on_failure, on_success  # noqa: E402

ARRIVAL_STOP_IDS = [
    "940GZZLUOXC",  # Oxford Circus          (Central / Victoria / Bakerloo)
    "940GZZLUKSX",  # King's Cross            (Northern / Piccadilly / Victoria / Circle)
    "940GZZLUVIC",  # Victoria                (Victoria / District / Circle)
    "940GZZLUWSP",  # Waterloo                (Jubilee / Northern / Bakerloo)
    "940GZZLULGN",  # London Bridge           (Jubilee / Northern)
    "940GZZLUPAC",  # Paddington              (Bakerloo / District / Circle)
    "940GZZLULVT",  # Liverpool Street        (Central / Circle / H&C)
    "940GZZLUCGN",  # Canary Wharf            (Jubilee)
    "940GZZLUGPK",  # Green Park              (Jubilee / Victoria / Piccadilly)
    "490000173RA",  # Bus stop (multi-modal example)
]

_STOP_FLAGS = " ".join(f"--stop {sid}" for sid in ARRIVAL_STOP_IDS)

PROJECT_DIR = "/opt/airflow"
DBT_PROJECT_DIR = f"{PROJECT_DIR}/tfl_staging"
DBT_FLAGS = (
    "--profiles-dir $DBT_PROFILES_DIR"
    " --log-path /tmp/dbt --target-path /tmp/dbt-target"
)

_default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

# ---------------------------------------------------------------------------
# DAG 1: ingest — every 15 minutes
# Fetches TfL API → RAW tables, then incrementally merges both staging
# tables so the three view-based marts always reflect the latest data.
# ---------------------------------------------------------------------------
with DAG(
    dag_id="tfl_ingest",
    description="Fetch TfL API → RAW + refresh staging tables.",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=_default_args,
    tags=["tfl", "portfolio"],
    on_success_callback=on_success,
    on_failure_callback=on_failure,
) as ingest_dag:

    ingest_line_status = BashOperator(
        task_id="ingest_line_status",
        bash_command=f"cd {PROJECT_DIR} && python src/main.py line-status",
    )

    ingest_arrivals = BashOperator(
        task_id="ingest_arrivals",
        bash_command=f"cd {PROJECT_DIR} && python src/main.py arrivals {_STOP_FLAGS}",
    )

    # Incremental merge of both staging tables — near-zero cost.
    dbt_refresh_staging = BashOperator(
        task_id="dbt_refresh_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt run"
            f" -s stg_tfl_arrivals stg_tfl_line_status {DBT_FLAGS}"
        ),
    )

    # SCD Type 2 snapshot — detects status changes and closes/opens records.
    # Runs after staging so it sees the freshly merged rows.
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot {DBT_FLAGS}",
    )

    [ingest_line_status, ingest_arrivals] >> dbt_refresh_staging >> dbt_snapshot

# ---------------------------------------------------------------------------
# DAG 2: transform — every hour
# Incrementally rebuilds the 5 historical mart tables, then runs schema
# tests scoped to marts only (avoids re-scanning staging tables).
# ---------------------------------------------------------------------------
with DAG(
    dag_id="tfl_transform",
    description="Incremental dbt mart rebuild + schema tests (hourly).",
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=_default_args,
    tags=["tfl", "portfolio"],
    on_success_callback=on_success,
    on_failure_callback=on_failure,
) as transform_dag:

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run -s marts {DBT_FLAGS}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test -s marts {DBT_FLAGS}",
    )

    dbt_run >> dbt_test
