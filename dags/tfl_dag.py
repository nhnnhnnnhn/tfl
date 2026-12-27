"""
dags/tfl_dag.py — TfL data pipeline, split into two DAGs:

  tfl_ingest    — every 15 minutes: TfL API → raw tables, then merge the staging
                  tables and record line status changes in the snapshot. The view-based
                  marts (current status, incoming trains, station disruption) read
                  staging, so they are fresh after each run.

  tfl_transform — hourly, at :10 so it does not start together with an ingest run:
                  check that raw data is fresh, then build and test the other marts.

A new environment needs one `dbt build` first: it loads the seeds and creates the views
that dbt_snapshot reads.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

# src/ is bind-mounted at /opt/airflow/src inside the container.
sys.path.insert(0, "/opt/airflow/src")
from notifications import on_failure, on_success  # noqa: E402
from stops import ARRIVAL_BUS_STOPS, ARRIVAL_STOPS  # noqa: E402

_STOP_FLAGS = " ".join(f"--stop {sid}" for sid in [*ARRIVAL_STOPS, *ARRIVAL_BUS_STOPS])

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
# ---------------------------------------------------------------------------
with DAG(
    dag_id="tfl_ingest",
    description="Fetch TfL API → raw + refresh staging tables.",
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

    dbt_refresh_staging = BashOperator(
        task_id="dbt_refresh_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt run -s staging {DBT_FLAGS}"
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
# ---------------------------------------------------------------------------
with DAG(
    dag_id="tfl_transform",
    description="Freshness check, then incremental dbt mart build + tests (hourly).",
    schedule="10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=_default_args,
    tags=["tfl", "portfolio"],
    on_success_callback=on_success,
    on_failure_callback=on_failure,
) as transform_dag:

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt source freshness {DBT_FLAGS}",
    )

    # `build` tests each model before the models that depend on it. Unit tests run in CI.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt build -s intermediate marts"
            f" --exclude-resource-type unit_test {DBT_FLAGS}"
        ),
    )

    dbt_source_freshness >> dbt_build
