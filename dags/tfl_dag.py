"""
dags/tfl_dag.py — TfL data pipeline orchestrated with Apache Airflow.

Task graph:
    ingest_line_status  ──┐
                          ├──► dbt_run ──► dbt_test
    ingest_arrivals    ──┘

Both ingest tasks run in parallel then fan into dbt_run.
Schedule: hourly. catchup=False so no back-fill on first deploy.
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

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="tfl_pipeline",
    description="Ingest TfL line status and arrivals, then transform with dbt.",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["tfl", "portfolio"],
    on_success_callback=on_success,
    on_failure_callback=on_failure,
) as dag:

    ingest_line_status = BashOperator(
        task_id="ingest_line_status",
        bash_command=f"cd {PROJECT_DIR} && python src/main.py line-status",
    )

    ingest_arrivals = BashOperator(
        task_id="ingest_arrivals",
        bash_command=f"cd {PROJECT_DIR} && python src/main.py arrivals {_STOP_FLAGS}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt run"
            " --profiles-dir $DBT_PROFILES_DIR"
            " --log-path /tmp/dbt --target-path /tmp/dbt-target"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt test"
            " --profiles-dir $DBT_PROFILES_DIR"
            " --log-path /tmp/dbt --target-path /tmp/dbt-target"
        ),
    )

    [ingest_line_status, ingest_arrivals] >> dbt_run >> dbt_test
